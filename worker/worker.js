// Permanent links. GET /go/<code> redirects to the active storage bot; GET /health checks D1.
// Holds no bot token and no SALT. The userbot writes the tables (see schema.sql).

const CODE_PATH = /^\/go\/([0-9A-Za-z]{12})$/;

const LOOKUP = `
  SELECT links.payload AS payload, links.generation AS generation,
         active.username AS username, active.generation AS active_generation
  FROM links LEFT JOIN active ON active.id = 1
  WHERE links.code = ?`;

function page(status, title, message, extra = {}) {
  const html = `<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark"><title>${title}</title></head>
<body style="font-family:system-ui,sans-serif;max-width:28rem;margin:20vh auto;padding:0 1rem;text-align:center">
<h1>${title}</h1><p>${message}</p></body></html>`;
  return new Response(html, {
    status,
    headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store", ...extra },
  });
}

const restoring = () => page(503, "Link is being restored",
  "Please try again later.", { "Retry-After": "600" });

export default {
  async fetch(request, env) {
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method not allowed", { status: 405, headers: { Allow: "GET, HEAD" } });
    }
    const { pathname } = new URL(request.url);
    try {
      if (pathname === "/health") {
        await env.DB.prepare("SELECT 1 FROM links LIMIT 1").first();
        return new Response("ok", { headers: { "Cache-Control": "no-store" } });
      }
      const match = CODE_PATH.exec(pathname);
      const row = match && await env.DB.prepare(LOOKUP).bind(match[1]).first();
      if (!row) return page(404, "Link not found", "This link does not exist or was removed.");
      // A payload from an older generation must never reach the new bot: wrong file risk.
      if (!row.username || row.generation !== row.active_generation) return restoring();
      return new Response(null, {
        status: 302,
        headers: {
          Location: `https://t.me/${row.username}?start=${encodeURIComponent(row.payload)}`,
          "Cache-Control": "no-store",
        },
      });
    } catch (error) {
      console.error("D1 error:", error.message);
      return page(503, "Temporarily unavailable", "Please try again in a few minutes.",
        { "Retry-After": "300" });
    }
  },
};
