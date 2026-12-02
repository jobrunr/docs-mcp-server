package io.jobrunr.docsmcp.hub.account;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * All persistence of the ops hub. Plain JDBC on purpose: a handful of tables, no ORM needed.
 */
@Repository
public class AccountStore {

    public static final String KIND_CONNECTOR = "connector";
    public static final String KIND_AGENT = "agent";
    public static final int MAX_DISCONNECTED_SNAPSHOTS = 32;

    private final JdbcClient jdbc;

    public AccountStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // ------------------------------------------------------------------ accounts

    public Optional<Account> findById(String id) {
        return jdbc.sql("SELECT * FROM hub_accounts WHERE id = ?").param(id).query(AccountStore::account).optional();
    }

    public Optional<Account> findByEmail(String email) {
        return jdbc.sql("SELECT * FROM hub_accounts WHERE email = ?").param(email.toLowerCase(Locale.ROOT)).query(AccountStore::account).optional();
    }

    public Account create(String email, String name, String company, String role, String useCase) {
        String id = UUID.randomUUID().toString();
        jdbc.sql("INSERT INTO hub_accounts (id, email, name, company, job_role, use_case, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .params(id, email.toLowerCase(Locale.ROOT), name, company, role, useCase, ts(Instant.now()))
                .update();
        return findById(id).orElseThrow();
    }

    /** Server-side provisioning only. There is intentionally no public endpoint for this flag. */
    public void setProEnabled(String accountId, boolean enabled) {
        jdbc.sql("UPDATE hub_accounts SET is_pro = ? WHERE id = ?").params(enabled, accountId).update();
    }

    /** @return true if this call verified the account, false if it was verified before */
    public boolean markVerified(String accountId) {
        return jdbc.sql("UPDATE hub_accounts SET verified_at = ? WHERE id = ? AND verified_at IS NULL")
                .params(ts(Instant.now()), accountId)
                .update() == 1;
    }

    /** Atomically claims the default cluster; concurrent first connections cannot overwrite one another. */
    public boolean claimClusterIfUnlinked(String accountId, String clusterId) {
        return jdbc.sql("UPDATE hub_accounts SET cluster_id = ? WHERE id = ? AND cluster_id IS NULL")
                .params(clusterId, accountId).update() == 1;
    }

    /** Atomically moves an OSS account after its previously linked cluster went away. */
    public boolean moveClusterIfCurrent(String accountId, String previousClusterId, String nextClusterId) {
        return jdbc.sql("UPDATE hub_accounts SET cluster_id = ? WHERE id = ? AND cluster_id = ?")
                .params(nextClusterId, accountId, previousClusterId).update() == 1;
    }

    // ------------------------------------------------------------------ magic links and sessions

    public String createMagicLink(String accountId, Duration ttl) {
        String secret = Tokens.random(48);
        jdbc.sql("INSERT INTO hub_magic_links (token_hash, account_id, expires_at) VALUES (?, ?, ?)")
                .params(Tokens.hash(secret), accountId, ts(Instant.now().plus(ttl)))
                .update();
        return secret;
    }

    @Transactional
    public Optional<String> consumeMagicLink(String secret) {
        String hash = Tokens.hash(secret);
        int used = jdbc.sql("UPDATE hub_magic_links SET used_at = ? WHERE token_hash = ? AND used_at IS NULL AND expires_at > ?")
                .params(ts(Instant.now()), hash, ts(Instant.now()))
                .update();
        if (used != 1) return Optional.empty();
        return jdbc.sql("SELECT account_id FROM hub_magic_links WHERE token_hash = ?").param(hash).query(String.class).optional();
    }

    public String createSession(String accountId, Duration ttl) {
        String secret = Tokens.random(48);
        jdbc.sql("INSERT INTO hub_sessions (token_hash, account_id, expires_at) VALUES (?, ?, ?)")
                .params(Tokens.hash(secret), accountId, ts(Instant.now().plus(ttl)))
                .update();
        return secret;
    }

    public Optional<String> accountForSession(String secret) {
        return jdbc.sql("SELECT account_id FROM hub_sessions WHERE token_hash = ? AND expires_at > ?")
                .params(Tokens.hash(secret), ts(Instant.now()))
                .query(String.class)
                .optional();
    }

    public void deleteSession(String secret) {
        jdbc.sql("DELETE FROM hub_sessions WHERE token_hash = ?").param(Tokens.hash(secret)).update();
    }

    // ------------------------------------------------------------------ connector and agent tokens

    public record IssuedTokens(String connectorToken, String agentToken) {
    }

    public record TokenOwner(String accountId, String scope) {
    }

    public record TokenInfo(String kind, String scope, String hint, Instant createdAt) {
    }

    /** Revokes the current tokens of the account and issues a new connector and agent token. */
    @Transactional
    public IssuedTokens issueTokens(String accountId, boolean operate) {
        // Serialize replacement for this account across concurrent HTTP requests and replicas.
        jdbc.sql("SELECT id FROM hub_accounts WHERE id = ? FOR UPDATE")
                .param(accountId).query(String.class).optional()
                .orElseThrow(() -> new IllegalArgumentException("Unknown account: " + accountId));
        Instant now = Instant.now();
        jdbc.sql("UPDATE hub_tokens SET revoked_at = ? WHERE account_id = ? AND revoked_at IS NULL").params(ts(now), accountId).update();
        jdbc.sql("DELETE FROM hub_current_tokens WHERE account_id = ?").param(accountId).update();
        String connectorToken = Tokens.connectorToken(operate);
        String agentToken = Tokens.agentToken();
        insertToken(accountId, KIND_CONNECTOR, operate ? "operate" : "read", connectorToken, now);
        insertToken(accountId, KIND_AGENT, null, agentToken, now);
        jdbc.sql("INSERT INTO hub_current_tokens (account_id, kind, token_hash) VALUES (?, ?, ?)")
                .params(accountId, KIND_CONNECTOR, Tokens.hash(connectorToken)).update();
        jdbc.sql("INSERT INTO hub_current_tokens (account_id, kind, token_hash) VALUES (?, ?, ?)")
                .params(accountId, KIND_AGENT, Tokens.hash(agentToken)).update();
        return new IssuedTokens(connectorToken, agentToken);
    }

    private void insertToken(String accountId, String kind, String scope, String token, Instant now) {
        jdbc.sql("INSERT INTO hub_tokens (id, account_id, kind, scope, token_hash, hint, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)")
                .params(UUID.randomUUID().toString(), accountId, kind, scope, Tokens.hash(token), Tokens.hint(token), ts(now))
                .update();
    }

    public Optional<TokenOwner> findActiveToken(String token, String kind) {
        return jdbc.sql("""
                        SELECT t.account_id, t.scope FROM hub_tokens t
                        JOIN hub_current_tokens slot ON slot.token_hash = t.token_hash
                        WHERE t.token_hash = ? AND t.kind = ? AND t.revoked_at IS NULL
                        """)
                .params(Tokens.hash(token), kind)
                .query((rs, i) -> new TokenOwner(rs.getString("account_id"), rs.getString("scope")))
                .optional();
    }

    public List<TokenInfo> activeTokens(String accountId) {
        return jdbc.sql("""
                        SELECT t.kind, t.scope, t.hint, t.created_at FROM hub_tokens t
                        JOIN hub_current_tokens slot ON slot.token_hash = t.token_hash
                        WHERE t.account_id = ? AND t.revoked_at IS NULL ORDER BY t.kind
                        """)
                .param(accountId)
                .query((rs, i) -> new TokenInfo(rs.getString("kind"), rs.getString("scope"), rs.getString("hint"), instant(rs, "created_at")))
                .list();
    }

    // ------------------------------------------------------------------ instances

    public record InstanceSnapshot(
            String accountId, String clusterId, String jobrunrVersion, String javaVersion, String framework,
            String storageProvider, Boolean redaction, Integer servers, Long recurringJobs,
            Long jobsScheduled, Long jobsEnqueued, Long jobsProcessing, Long jobsFailed, Long jobsSucceeded,
            Instant firstConnectedAt, Instant snapshotAt) {
    }

    /** A Pro account that connected an extra cluster keeps its original default pinned after downgrade. */
    public void markProMultiClusterSeen(String accountId) {
        jdbc.sql("UPDATE hub_accounts SET pro_multi_cluster_seen = TRUE WHERE id = ? AND pro_multi_cluster_seen = FALSE")
                .param(accountId).update();
    }

    public boolean hadProMultiCluster(String accountId) {
        return jdbc.sql("SELECT pro_multi_cluster_seen FROM hub_accounts WHERE id = ?")
                .param(accountId).query(Boolean.class).optional().orElse(false);
    }

    /** @return true if this is the first snapshot stored for this account and cluster */
    @Transactional
    public boolean saveInstance(InstanceSnapshot s) {
        if (s.clusterId() == null) throw new IllegalArgumentException("A snapshot needs a cluster id");
        // Serialize the update-then-insert path for simultaneous nodes of one cluster.
        jdbc.sql("SELECT id FROM hub_accounts WHERE id = ? FOR UPDATE").param(s.accountId())
                .query(String.class).optional().orElseThrow();
        int updated = jdbc.sql("""
                        UPDATE hub_cluster_snapshots SET jobrunr_version = ?, java_version = ?, framework = ?, storage_provider = ?,
                            redaction = ?, servers = ?, recurring_jobs = ?, jobs_scheduled = ?, jobs_enqueued = ?, jobs_processing = ?,
                            jobs_failed = ?, jobs_succeeded = ?, snapshot_at = ?
                        WHERE account_id = ? AND cluster_id = ?""")
                .params(s.jobrunrVersion(), s.javaVersion(), s.framework(), s.storageProvider(), s.redaction(), s.servers(),
                        s.recurringJobs(), s.jobsScheduled(), s.jobsEnqueued(), s.jobsProcessing(), s.jobsFailed(), s.jobsSucceeded(),
                        ts(s.snapshotAt()), s.accountId(), s.clusterId())
                .update();
        if (updated == 1) return false;
        jdbc.sql("""
                        INSERT INTO hub_cluster_snapshots (account_id, cluster_id, jobrunr_version, java_version, framework, storage_provider, redaction,
                            servers, recurring_jobs, jobs_scheduled, jobs_enqueued, jobs_processing, jobs_failed, jobs_succeeded,
                            first_connected_at, snapshot_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""")
                .params(s.accountId(), s.clusterId(), s.jobrunrVersion(), s.javaVersion(), s.framework(), s.storageProvider(), s.redaction(),
                        s.servers(), s.recurringJobs(), s.jobsScheduled(), s.jobsEnqueued(), s.jobsProcessing(), s.jobsFailed(), s.jobsSucceeded(),
                        ts(s.snapshotAt()), ts(s.snapshotAt()))
                .update();
        return true;
    }

    public Optional<InstanceSnapshot> findInstance(String accountId, String clusterId) {
        if (clusterId == null) return Optional.empty();
        Optional<InstanceSnapshot> current = jdbc.sql("""
                        SELECT * FROM hub_cluster_snapshots WHERE account_id = ? AND cluster_id = ?""")
                .params(accountId, clusterId).query(AccountStore::instance).optional();
        if (current.isPresent()) return current;
        return jdbc.sql("SELECT * FROM hub_instances WHERE account_id = ? AND cluster_id = ?")
                .params(accountId, clusterId).query(AccountStore::instance).optional();
    }

    public List<InstanceSnapshot> findInstances(String accountId) {
        return jdbc.sql("SELECT * FROM hub_cluster_snapshots WHERE account_id = ? ORDER BY snapshot_at DESC")
                .param(accountId).query(AccountStore::instance).list();
    }

    /** Keep every connected cluster plus the default, but only recent disconnected history. */
    @Transactional
    public int pruneDisconnectedSnapshots(String accountId, Set<String> connectedClusterIds) {
        jdbc.sql("SELECT id FROM hub_accounts WHERE id = ? FOR UPDATE")
                .param(accountId).query(String.class).optional().orElseThrow();
        String defaultClusterId = findById(accountId).orElseThrow().clusterId();
        List<String> ids = jdbc.sql("SELECT cluster_id FROM hub_cluster_snapshots WHERE account_id = ? ORDER BY snapshot_at DESC, cluster_id")
                .param(accountId).query(String.class).list();
        int disconnected = 0;
        int removed = 0;
        for (String id : ids) {
            if (id.equals(defaultClusterId) || connectedClusterIds.contains(id)) continue;
            if (++disconnected <= MAX_DISCONNECTED_SNAPSHOTS) continue;
            removed += jdbc.sql("DELETE FROM hub_cluster_snapshots WHERE account_id = ? AND cluster_id = ?")
                    .params(accountId, id).update();
        }
        return removed;
    }

    // ------------------------------------------------------------------ usage and lead events

    public record ToolCall(String toolName, boolean success, long latencyMs, Instant occurredAt) {
    }

    public void recordToolCall(String accountId, String toolName, boolean success, long latencyMs, String userAgent) {
        jdbc.sql("INSERT INTO hub_tool_calls (account_id, tool_name, success, latency_ms, user_agent, occurred_at) VALUES (?, ?, ?, ?, ?, ?)")
                .params(accountId, toolName, success, latencyMs, truncate(userAgent, 300), ts(Instant.now()))
                .update();
    }

    public List<ToolCall> recentToolCalls(String accountId, int limit) {
        return jdbc.sql("SELECT tool_name, success, latency_ms, occurred_at FROM hub_tool_calls WHERE account_id = ? ORDER BY occurred_at DESC, id DESC LIMIT " + limit)
                .param(accountId)
                .query((rs, i) -> new ToolCall(rs.getString("tool_name"), rs.getBoolean("success"), rs.getLong("latency_ms"), instant(rs, "occurred_at")))
                .list();
    }

    public void recordLeadEvent(String accountId, String event, String detail) {
        jdbc.sql("INSERT INTO hub_lead_events (account_id, event, detail, occurred_at) VALUES (?, ?, ?, ?)")
                .params(accountId, event, truncate(detail, 500), ts(Instant.now()))
                .update();
    }

    // ------------------------------------------------------------------ attribution

    /** Keeps the first attribution an account gets; later signups with the same email do not overwrite it. */
    public void recordAttribution(String accountId, Attribution a) {
        if (a == null || a.isEmpty() || findAttribution(accountId).isPresent()) return;
        try {
            jdbc.sql("""
                            INSERT INTO hub_account_attribution (account_id, utm_source, utm_medium, utm_campaign, utm_term, utm_content,
                                                                 li_fat_id, visitor_id, landing_url, referrer, captured_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""")
                    .params(accountId, a.utmSource(), a.utmMedium(), a.utmCampaign(), a.utmTerm(), a.utmContent(),
                            a.liFatId(), a.visitorId(), a.landingUrl(), a.referrer(), ts(Instant.now()))
                    .update();
        } catch (org.springframework.dao.DuplicateKeyException ignored) {
            // a concurrent signup for the same account stored its attribution first; first one wins
        }
    }

    public Optional<Attribution> findAttribution(String accountId) {
        return jdbc.sql("SELECT * FROM hub_account_attribution WHERE account_id = ?").param(accountId)
                .query((rs, rowNum) -> new Attribution(rs.getString("utm_source"), rs.getString("utm_medium"),
                        rs.getString("utm_campaign"), rs.getString("utm_term"), rs.getString("utm_content"),
                        rs.getString("li_fat_id"), rs.getString("visitor_id"), rs.getString("landing_url"),
                        rs.getString("referrer")))
                .optional();
    }

    public boolean hasLeadEvent(String accountId, String event) {
        return jdbc.sql("SELECT COUNT(*) FROM hub_lead_events WHERE account_id = ? AND event = ?")
                .params(accountId, event).query(Long.class).single() > 0;
    }

    // ------------------------------------------------------------------ helpers

    private static Account account(ResultSet rs, int rowNum) throws SQLException {
        return new Account(rs.getString("id"), rs.getString("email"), rs.getString("name"), rs.getString("company"),
                rs.getString("job_role"), rs.getString("use_case"), rs.getString("cluster_id"),
                instant(rs, "created_at"), instant(rs, "verified_at"), rs.getBoolean("is_pro"));
    }

    private static InstanceSnapshot instance(ResultSet rs, int rowNum) throws SQLException {
        return new InstanceSnapshot(
                rs.getString("account_id"), rs.getString("cluster_id"), rs.getString("jobrunr_version"), rs.getString("java_version"),
                rs.getString("framework"), rs.getString("storage_provider"), (Boolean) rs.getObject("redaction"),
                (Integer) rs.getObject("servers"), longOrNull(rs, "recurring_jobs"), longOrNull(rs, "jobs_scheduled"),
                longOrNull(rs, "jobs_enqueued"), longOrNull(rs, "jobs_processing"), longOrNull(rs, "jobs_failed"),
                longOrNull(rs, "jobs_succeeded"), instant(rs, "first_connected_at"), instant(rs, "snapshot_at"));
    }

    private static Timestamp ts(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp timestamp = rs.getTimestamp(column);
        return timestamp == null ? null : timestamp.toInstant();
    }

    private static Long longOrNull(ResultSet rs, String column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : value;
    }

    private static String truncate(String s, int max) {
        return s == null || s.length() <= max ? s : s.substring(0, max);
    }
}
