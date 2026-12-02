package io.jobrunr.docsmcp.hub.account;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AttributionTest {

    @Test
    void keepsUtmTagsAndDropsWhatIsNotSafeToStore() {
        Map<String, String> raw = new HashMap<>();
        raw.put("utm_source", " linkedin ");
        raw.put("utm_content", "a8-two-lines");
        raw.put("visitor_id", "not a valid id!");
        raw.put("landing_url", "https://mcp.jobrunr.io/verify?x=1#secret-sign-in-token");
        raw.put("referrer", "javascript:alert(1)");
        raw.put("unexpected", "ignored");

        Attribution a = Attribution.from(raw);

        assertThat(a.utmSource()).isEqualTo("linkedin");
        assertThat(a.utmContent()).isEqualTo("a8-two-lines");
        assertThat(a.visitorId()).isNull();
        assertThat(a.landingUrl()).isEqualTo("https://mcp.jobrunr.io/verify?x=1");
        assertThat(a.referrer()).isNull();
        assertThat(a.toMap()).containsOnlyKeys("utm_source", "utm_content", "landing_url");
    }

    @Test
    void nothingUsableMeansNoAttribution() {
        assertThat(Attribution.from(null)).isNull();
        assertThat(Attribution.from(Map.of("utm_source", "  ", "referrer", "ftp://example.invalid"))).isNull();
    }

    @Test
    void longValuesAreCut() {
        Attribution a = Attribution.from(Map.of("utm_campaign", "x".repeat(5000)));
        assertThat(a.utmCampaign()).hasSize(200);
    }
}
