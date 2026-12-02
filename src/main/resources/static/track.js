/*
 * Measurement for the hub pages. A file, not an inline snippet, because the CSP allows no inline scripts.
 *
 * 1. Remembers where the visitor came from (UTM tags, LinkedIn click id, landing page, referrer) in localStorage, so
 *    the signup form can send it with the signup. A visit with new UTM tags replaces what was stored.
 * 2. jobrunr.io attribution pixel: a page view to ping.jobrunr.io with the jr_vid visitor id that www.jobrunr.io uses.
 *    pixel.js (copy events on code blocks) is only loaded where the script tag has data-code-events, never on the
 *    account page: its code blocks hold live tokens.
 * 3. LinkedIn Insight Tag (partner 6774980), and window.jrMcpTrackSignup() for the "JobRunr MCP account sign-up"
 *    conversion (30929940), called by signup.js when a signup succeeds.
 *
 * URLs are sent without their fragment: the verify page carries the sign-in secret there. That page does not load
 * this script.
 */
(function () {
  var KEY = "jr_mcp_attribution";
  var LINKEDIN_PARTNER = "6774980";
  var SIGNUP_CONVERSION = 30929940;
  var FIELDS = ["utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "li_fat_id"];
  var script = document.currentScript;
  var pageUrl = location.origin + location.pathname + location.search;

  // ---------------------------------------------------------------- 1. where the visitor came from
  try {
    var params = new URLSearchParams(location.search);
    var fresh = {};
    var tagged = false;
    FIELDS.forEach(function (f) {
      var v = params.get(f);
      if (v) { fresh[f] = v.slice(0, 500); tagged = true; }
    });
    var stored = null;
    try { stored = JSON.parse(localStorage.getItem(KEY) || "null"); } catch (e) { stored = null; }
    if (tagged || !stored) {
      var ref = document.referrer && document.referrer.indexOf(location.origin) !== 0 ? document.referrer : "";
      fresh.landing_url = pageUrl.slice(0, 1000);
      if (ref) fresh.referrer = ref.split("#")[0].slice(0, 1000);
      localStorage.setItem(KEY, JSON.stringify(fresh));
    }
  } catch (e) { /* storage blocked: the signup still works, without attribution */ }

  window.jrMcpAttribution = function () {
    var out = {};
    try { out = JSON.parse(localStorage.getItem(KEY) || "{}") || {}; } catch (e) { out = {}; }
    var vid = window.jrVisitorId || (document.cookie.match(/(?:^|; )jr_vid=([A-Za-z0-9_-]{8,64})/) || [])[1];
    if (vid) out.visitor_id = vid;
    return out;
  };

  // ---------------------------------------------------------------- 2. jobrunr.io attribution pixel
  (function () {
    var id = null, m = document.cookie.match(/(?:^|; )jr_vid=([A-Za-z0-9_-]{8,64})/);
    if (m) id = m[1];
    try { id = id || localStorage.getItem("jr_vid"); } catch (e) {}
    if (!id) id = (window.crypto && crypto.randomUUID) ? crypto.randomUUID().replace(/-/g, "") : String(Math.random()).slice(2) + Date.now();
    window.jrVisitorId = id;
    window.jrPixelSent = true;
    var img = new Image();
    img.src = "https://ping.jobrunr.io/pixel.php?url=" + encodeURIComponent(pageUrl)
      + "&ref=" + encodeURIComponent((document.referrer || "").split("#")[0]) + "&vid=" + id;
    // pixel.js keeps the id in the shared .jobrunr.io cookie and records copies from code blocks
    if (script && script.hasAttribute("data-code-events")) {
      var s = document.createElement("script");
      s.async = true;
      s.src = "https://ping.jobrunr.io/pixel.js";
      document.head.appendChild(s);
    } else {
      var host = location.hostname.split(".").slice(-2).join(".");
      document.cookie = "jr_vid=" + id + "; Max-Age=" + (2 * 365 * 86400) + "; Path=/; SameSite=Lax"
        + (location.protocol === "https:" ? "; Secure" : "") + (host.indexOf(".") > 0 ? "; Domain=." + host : "");
    }
  })();

  // ---------------------------------------------------------------- 3. LinkedIn Insight Tag
  window._linkedin_partner_id = LINKEDIN_PARTNER;
  window._linkedin_data_partner_ids = window._linkedin_data_partner_ids || [];
  window._linkedin_data_partner_ids.push(LINKEDIN_PARTNER);
  if (!window.lintrk) {
    window.lintrk = function (a, b) { window.lintrk.q.push([a, b]); };
    window.lintrk.q = [];
  }
  var tag = document.createElement("script");
  tag.async = true;
  tag.src = "https://snap.licdn.com/li.lms-analytics/insight.min.js";
  document.head.appendChild(tag);

  window.jrMcpTrackSignup = function () {
    try { window.lintrk("track", { conversion_id: SIGNUP_CONVERSION }); } catch (e) {}
  };
})();
