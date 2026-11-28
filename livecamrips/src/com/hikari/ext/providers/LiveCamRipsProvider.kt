package com.hikari.ext.providers

import com.hikari.ext.HikariCatalog
import com.hikari.ext.HikariEpisode
import com.hikari.ext.HikariMedia
import com.hikari.ext.HikariMediaType
import com.hikari.ext.HikariNet
import com.hikari.ext.HikariProvider
import com.hikari.ext.HikariStream
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.net.URLEncoder

/**
 * LiveCamRips (livecamrips.to) — camrip archive (Chaturbate, Stripchat,
 * Camsoda, BongaCams, Cam4).
 *
 * Server-rendered grid pages, no API needed:
 *  - browse: `/` (latest), `/category/<Name>[/N]`, `/website/<Name>[/N]`,
 *    `/tag/<tag>[/N]`, `/model/<id>/<name>[/N]`
 *  - video page: `/video/<id>` embeds the file host in
 *    `iframe#iframe-video` (abstream.to / uqload.vc / streamcash / dood …)
 *  - search: POST `/search` (`_token` + `search=<model>`)
 *
 * Streams are captured in a real WebView ([HikariNet.resolveWithWebView])
 * so every file host works without per-host unpacking; a direct
 * iframe-HTML regex is the headerless fallback.
 */
class LiveCamRipsProvider : HikariProvider {

    override val id = "livecamrips"
    override val name = "LiveCamRips"
    override val mainUrl = "https://livecamrips.to"
    override val description = "Camrip archive — Chaturbate, Stripchat, Camsoda, BongaCams, Cam4. Latest, categories, sites, tags and model search, direct file-host streams."
    override val version = 1
    override val tvTypes = setOf(HikariMediaType.MOVIE)

    override suspend fun getEpisodes(media: HikariMedia): List<HikariEpisode>? = null

    private val pageHeaders = mapOf(
        "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language" to "en-US,en;q=0.9",
    )

    companion object {
        private const val BASE = "https://livecamrips.to"
        private const val CACHE_TTL_MS = 300_000L

        private val htmlCache = HashMap<String, Pair<Long, String>>()
        private val cacheMutex = Mutex()
    }

    private data class Row(val path: String, val label: String)

    private val categories = listOf(
        Row("", "Latest"),
        Row("category/Featured", "Featured"),
        Row("category/All", "All"),
        Row("category/Female", "Female"),
        Row("category/Couple", "Couple"),
        Row("category/Trans", "Trans"),
        Row("website/Chaturbate", "Chaturbate"),
        Row("website/Stripchat", "Stripchat"),
        Row("website/Camsoda", "Camsoda"),
        Row("website/BongaCams", "BongaCams"),
        Row("website/Cam4", "Cam4"),
        Row("tag/lovense", "#lovense"),
        Row("tag/squirt", "#squirt"),
        Row("tag/bigboobs", "#bigboobs"),
        Row("tag/teen", "#teen"),
        Row("tag/anal", "#anal"),
        Row("tag/latina", "#latina"),
        Row("tag/asian", "#asian"),
        Row("tag/milf", "#milf"),
        Row("tag/ebony", "#ebony"),
        Row("tag/bigass", "#bigass"),
        Row("tag/cum", "#cum"),
    )

    override fun catalogs(): List<HikariCatalog> = categories.mapIndexed { i, r ->
        HikariCatalog("cat_$i", r.label, HikariMediaType.MOVIE, rawType = r.path)
    }

    override suspend fun getCatalog(catalog: HikariCatalog, page: Int): List<HikariMedia> {
        val path = catalog.rawType.trim().trim { it == '/' }
        val base = if (path.isBlank()) BASE else "$BASE/$path"
        val url = if (page <= 1) {
            if (path.isBlank()) "$BASE/" else base
        } else {
            "$base/$page"
        }
        return parseGrid(getCached(url) ?: return emptyList())
    }

    override suspend fun search(query: String, page: Int): List<HikariMedia> {
        val q = query.trim()
        if (q.isBlank()) return emptyList()
        if (page > 2) return emptyList()
        // Site search is POST /search with a CSRF token ("Search Model").
        return try {
            val home = getCached("$BASE/") ?: return emptyList()
            val token = Regex("""name="_token"[^>]*value="([^"]+)"""").find(home)?.groupValues?.get(1)
                ?: Regex("""name="_token" value="([^"]+)"""").find(home)?.groupValues?.get(1)
                ?: return emptyList()
            val body = "_token=${encode(token)}&search=${encode(q)}"
            val url = if (page <= 1) "$BASE/search" else "$BASE/search?page=$page"
            val headers = pageHeaders + mapOf("Referer" to "$BASE/", "Origin" to BASE)
            val html = HikariNet.postString(url, body, headers, "application/x-www-form-urlencoded")
                ?: return emptyList()
            parseGrid(html)
        } catch (_: Exception) {
            emptyList()
        }
    }

    override suspend fun getMeta(media: HikariMedia): HikariMedia {
        val page = getCached("$BASE/video/${media.id}/") ?: return media
        val h1 = Regex("""<h1[^>]*>([\s\S]{0,800})</h1>""").find(page)?.groupValues?.get(1)
            ?.let { stripTags(it) }?.takeIf { it.isNotBlank() }
        val topic = Regex("""<strong>Topic:\s*</strong>([^<]*)</p>""").find(page)?.groupValues?.get(1)?.trim()
        val model = Regex("""/model/\d+/[^"]*"[^>]*>\s*<span[^>]*>([^<]+)</span>""").find(page)?.groupValues?.get(1)?.trim()
        val site = Regex("""/website/([^"]+)"[^>]*>\s*<span[^>]*>([^<]+)</span>""").find(page)?.groupValues?.get(2)?.trim()
        val poster = Regex("""<img[^>]*class="img-fluid"[^>]*src="([^"]+)"""").find(page)?.groupValues?.get(1)
            ?: Regex("""<img[^>]*src="([^"]+)"[^>]*class="img-fluid"""").find(page)?.groupValues?.get(1)
        val overview = buildString {
            if (!topic.isNullOrBlank()) append(topic)
            val bits = mutableListOf<String>()
            if (!model.isNullOrBlank()) bits += model
            if (!site.isNullOrBlank()) bits += site
            if (bits.isNotEmpty()) {
                if (isNotEmpty()) append(" · ")
                append(bits.joinToString(" · "))
            }
        }.trim()
        return media.copy(
            title = h1?.replace(Regex("""\s*-\s*Chaturbate\s*$"""), "")?.takeIf { it.isNotBlank() } ?: media.title,
            posterUrl = poster?.takeIf { it.startsWith("http") } ?: media.posterUrl,
            overview = overview.ifBlank { null },
        )
    }

    override suspend fun getStreams(media: HikariMedia, episode: HikariEpisode?): List<HikariStream> {
        val pageUrl = "$BASE/video/${media.id}"
        val page = HikariNet.getStringSmart(pageUrl, pageHeaders) ?: return emptyList()
        val iframe = Regex("""<iframe[^>]*id="iframe-video"[^>]*src="([^"]+)"""").find(page)?.groupValues?.get(1)
            ?: Regex("""<iframe[^>]*src="([^"]+)"[^>]*id="iframe-video"""").find(page)?.groupValues?.get(1)
            ?: Regex("""<iframe[^>]*src="([^"]*(?:abstream|uqload|dood|stream|embed|video)[^"]*)"""").find(page)?.groupValues?.get(1)
        // 1) WebView capture on the video page itself (follows the iframe).
        val capture = Regex("""https?://[^"'\s<>]+\.(?:m3u8|mp4)[^"'\s<>]*""")
        val found = runCatching {
            HikariNet.resolveWithWebView(pageUrl, capture, timeoutMs = 45_000)
        }.getOrDefault(emptyList())
        if (found.isNotEmpty()) {
            return found.map {
                HikariStream(
                    name = if (it.url.contains(".m3u8")) "HLS" else "MP4",
                    url = it.url,
                    headers = mapOf(
                        "Referer" to (iframe ?: pageUrl),
                        "User-Agent" to HikariNet.browserHeaders.getValue("User-Agent"),
                    ),
                    isM3u8 = it.url.contains(".m3u8"),
                )
            }
        }
        // 2) Fallback: scrape the iframe HTML directly.
        if (iframe.isNullOrBlank()) return emptyList()
        val iframeUrl = if (iframe.startsWith("http")) iframe else "$BASE$iframe"
        val player = HikariNet.getStringSmart(iframeUrl, pageHeaders + mapOf("Referer" to pageUrl)) ?: return emptyList()
        val urls = LinkedHashSet<String>()
        Regex("""https?://[^"'\s<>\\]+\.(?:m3u8|mp4)[^"'\s<>\\]*""").findAll(player).forEach {
            urls += it.value.replace("\\/", "/")
        }
        Regex("""file\s*:\s*"(https?://[^"]+)"""").findAll(player).forEach { urls += it.groupValues[1] }
        return urls.map {
            HikariStream(
                name = if (it.contains(".m3u8")) "HLS" else "MP4",
                url = it,
                headers = mapOf("Referer" to iframeUrl),
                isM3u8 = it.contains(".m3u8"),
            )
        }
    }

    // ------------------------------------------------------------------
    // HTML helpers
    // ------------------------------------------------------------------

    private fun parseGrid(html: String): List<HikariMedia> {
        val out = LinkedHashMap<String, HikariMedia>()
        val parts = html.split("tm-video-item\" video-id=\"")
        for (i in 1 until parts.size) {
            val c = parts[i]
            val id = c.substringBefore("\"").trim()
            if (id.isBlank() || !id.all { it.isDigit() }) continue
            val img = Regex("""<img[^>]*src="([^"]+)"""").find(c)?.groupValues?.get(1)
            val dur = Regex("""tm-bg-dark">\s*([^<]+?)\s*</span>""").find(c)?.groupValues?.get(1)?.trim()
            val model = Regex("""/model/\d+/[^"]*"[^>]*>\s*<span[^>]*>([^<]+)</span>""").find(c)?.groupValues?.get(1)?.trim()
            val site = Regex("""/website/[^"]*"[^>]*>\s*<span[^>]*>([^<]+)</span>""").find(c)?.groupValues?.get(1)?.trim()
            val cat = Regex("""/category/[^"]*"[^>]*>\s*<span[^>]*>([^<]+)</span>""").find(c)?.groupValues?.get(1)?.trim()
            val date = Regex("""(\d{4}-\d{2}-\d{2} \d{1,2}:\d{2} [AP]M)""").find(c)?.groupValues?.get(1)?.trim()
            val title = when {
                !model.isNullOrBlank() && !dur.isNullOrBlank() -> "$model · $dur"
                !model.isNullOrBlank() -> model
                else -> "Video $id"
            }
            val overview = listOfNotNull(site, cat, date, dur?.let { "⏱ $it" }).joinToString(" · ").ifBlank { null }
            out[id] = HikariMedia(
                id = id,
                title = title,
                type = HikariMediaType.MOVIE,
                posterUrl = img?.takeIf { it.startsWith("http") },
                overview = overview,
                genres = listOfNotNull(site, cat).filter { it.isNotBlank() },
            )
        }
        // Fallback: bare /video/<id> links (search pages sometimes differ).
        if (out.isEmpty()) {
            for (m in Regex("""/video/(\d+)"""").findAll(html)) {
                val id = m.groupValues[1]
                out.putIfAbsent(id, HikariMedia(id = id, title = "Video $id", type = HikariMediaType.MOVIE))
            }
        }
        return out.values.toList()
    }

    private fun stripTags(s: String): String =
        s.replace(Regex("""<[^>]+>"""), " ").replace(Regex("""\s+"""), " ").trim()

    private fun encode(s: String): String =
        URLEncoder.encode(s, "UTF-8").replace("+", "%20")

    private suspend fun getCached(url: String): String? {
        val now = System.currentTimeMillis()
        cacheMutex.withLock {
            htmlCache[url]?.let { (t, html) ->
                if (now - t < CACHE_TTL_MS) return html
            }
        }
        val html = HikariNet.getStringSmart(url, pageHeaders) ?: return null
        cacheMutex.withLock {
            if (htmlCache.size > 40) htmlCache.clear()
            htmlCache[url] = now to html
        }
        return html
    }
}
