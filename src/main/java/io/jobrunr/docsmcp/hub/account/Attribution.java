package io.jobrunr.docsmcp.hub.account;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Where a signup came from, as the signup page saw it: the UTM tags and LinkedIn click id of the visit that brought the
 * person in, the page they landed on, the referring site and the jobrunr.io attribution pixel's visitor id
 * ({@code jr_vid}, shared with www.jobrunr.io). Stored once per account, on the signup that created it.
 */
public record Attribution(String utmSource, String utmMedium, String utmCampaign, String utmTerm, String utmContent,
                          String liFatId, String visitorId, String landingUrl, String referrer) {

    private static final Pattern VISITOR_ID = Pattern.compile("^[A-Za-z0-9_-]{8,64}$");

    /** Builds an attribution from the untrusted map the signup page sends; null when nothing usable is in it. */
    public static Attribution from(Map<String, String> raw) {
        if (raw == null || raw.isEmpty()) return null;
        String visitorId = clean(raw.get("visitor_id"), 64);
        Attribution attribution = new Attribution(
                clean(raw.get("utm_source"), 200), clean(raw.get("utm_medium"), 200), clean(raw.get("utm_campaign"), 200),
                clean(raw.get("utm_term"), 200), clean(raw.get("utm_content"), 200), clean(raw.get("li_fat_id"), 500),
                visitorId != null && VISITOR_ID.matcher(visitorId).matches() ? visitorId : null,
                httpUrl(clean(raw.get("landing_url"), 1000)), httpUrl(clean(raw.get("referrer"), 1000)));
        return attribution.isEmpty() ? null : attribution;
    }

    public boolean isEmpty() {
        return toMap().isEmpty();
    }

    /** Only the fields that are set, with the snake_case names the webhook and attribution tool use. */
    public Map<String, Object> toMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        put(map, "utm_source", utmSource);
        put(map, "utm_medium", utmMedium);
        put(map, "utm_campaign", utmCampaign);
        put(map, "utm_term", utmTerm);
        put(map, "utm_content", utmContent);
        put(map, "li_fat_id", liFatId);
        put(map, "visitor_id", visitorId);
        put(map, "landing_url", landingUrl);
        put(map, "referrer", referrer);
        return map;
    }

    private static void put(Map<String, Object> map, String key, String value) {
        if (value != null) map.put(key, value);
    }

    private static String clean(String value, int max) {
        if (value == null) return null;
        String trimmed = value.strip().replaceAll("\\p{Cntrl}", "");
        if (trimmed.isEmpty()) return null;
        return trimmed.length() <= max ? trimmed : trimmed.substring(0, max);
    }

    /** Keeps http(s) URLs without their fragment (the verify page carries the sign-in secret there). */
    private static String httpUrl(String value) {
        if (value == null || !(value.startsWith("https://") || value.startsWith("http://"))) return null;
        int hash = value.indexOf('#');
        return hash >= 0 ? value.substring(0, hash) : value;
    }
}
