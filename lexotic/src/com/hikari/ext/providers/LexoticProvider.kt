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
import org.json.JSONObject

/**
 * Lexotic (lexotic.com) — recorded cam shows (Chaturbate, BongaCams,
 * MyFreeCams, Stripchat, Cam4). Server-rendered grids with path pagination
 * (`/page/N/`, `/<section>/page/N/`, `/search/<q>/page/N/`); site search is
 * `GET /?q=<query>` (canonical `/search/<query>/`).
 *
 * Videos are hosted on a PeerTube instance (dataraid.cc): each video page
 * embeds `https://dataraid.cc/videos/embed/<uuid>`, which is resolved through
 * the public PeerTube API (`/api/v1/videos/<uuid>`) into HLS playlists —
 * no WebView needed. A WebView capture of the page is kept as fallback
 * (self-hosted PeerTube serves no preroll ads).
 *
 * Media ids are the absolute video-page URLs (videos live on per-model
 * subdomains like `<model>.lexotic.com/video/<id>-<slug>/`).
 */
class LexoticProvider : HikariProvider {

    override val id = "lexotic"
    override val name = "Lexotic"
    override val mainUrl = "https://lexotic.com"
    override val description = "Recorded cam shows — Chaturbate, BongaCams, MyFreeCams, Stripchat, Cam4. Full-length streams with direct HLS."
    override val version = 1
    override val tvTypes = setOf(HikariMediaType.MOVIE)

    override suspend fun getEpisodes(media: HikariMedia): List<HikariEpisode>? = null

    private val pageHeaders = mapOf(
        "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language" to "en-US,en;q=0.9",
    )

    companion object {
        private const val BASE = "https://lexotic.com"
        private const val PT = "https://dataraid.cc"
        private const val CACHE_TTL_MS = 300_000L

        private val htmlCache = HashMap<String, Pair<Long, String>>()
        private val cacheMutex = Mutex()

        private val SOURCE_NAMES = mapOf(
            "CB" to "Chaturbate",
            "C4" to "Cam4",
            "BC" to "BongaCams",
            "MFC" to "MyFreeCams",
            "SC" to "Stripchat",
        )
    }

    private data class Row(val path: String, val label: String, val query: String = "")

    private val rows = listOf(
        Row("", "Latest"),
        Row("", "Most Viewed", "?sort=viewed"),
        Row("", "Longest", "?sort=longest"),
        Row("", "Most Liked", "?sort=liked"),
        Row("female-cams/", "Girls"),
        Row("couple-cams/", "Couples"),
        Row("male-cams/", "Guys"),
        Row("trans-cams/", "Trans"),
        Row("source/Chaturbate/", "Chaturbate"),
        Row("source/BongaCams/", "BongaCams"),
        Row("source/MyFreeCams/", "MyFreeCams"),
        Row("source/Stripchat/", "Stripchat"),
        Row("source/Cam4/", "Cam4"),
    )

    override fun catalogs(): List<HikariCatalog> = rows.mapIndexed { i, r ->
        HikariCatalog("cat_$i", r.label, HikariMediaType.MOVIE, rawType = r.path + r.query)
    }

    private fun gridUrl(rawType: String, page: Int): String {
        val path = rawType.substringBefore("?")
        val query = if ("?" in rawType) "?" + rawType.substringAfter("?") else ""
        val seg = if (page > 1) "page/$page/" else ""
        return "$BASE/$path$seg$query"
    }

    override suspend fun getCatalog(catalog: HikariCatalog, page: Int): List<HikariMedia> {
        if (page > 200) return emptyList()
        val html = getCachedSmart(gridUrl(catalog.rawType.trim(), page)) ?: return emptyList()
        return parseGrid(html)
    }

    override suspend fun search(query: String, page: Int): List<HikariMedia> {
        val q = query.trim()
        if (q.isBlank() || page > 50) return emptyList()
        val enc = encode(q)
        val url = if (page <= 1) "$BASE/search/$enc/" else "$BASE/search/$enc/page/$page/"
        return parseGrid(getCachedSmart(url) ?: return emptyList())
    }

    override suspend fun getMeta(media: HikariMedia): HikariMedia {
        val page = getCachedSmart(media.id) ?: return media
        val title = Regex("""<meta[^>]*property="og:title"[^>]*content="([^"]+)"""")
            .find(page)?.groupValues?.get(1)?.trim()?.takeIf { it.isNotBlank() }
        val poster = Regex("""<meta[^>]*property="og:image"[^>]*content="([^"]+)"""")
            .find(page)?.groupValues?.get(1)?.takeIf { it.startsWith("http") }
        val desc = Regex("""<meta[^>]*property="og:description"[^>]*content="([^"]+)"""")
            .find(page)?.groupValues?.get(1)?.trim()
            ?: Regex("""<meta[^>]*name="description"[^>]*content="([^"]+)"""")
                .find(page)?.groupValues?.get(1)?.trim()
        return media.copy(
            title = title ?: media.title,
            posterUrl = poster ?: media.posterUrl,
            overview = desc?.takeIf { it.isNotBlank() } ?: media.overview,
        )
    }

    override suspend fun getStreams(media: HikariMedia, episode: HikariEpisode?): List<HikariStream> {
        val pageUrl = media.id
        val page = HikariNet.getStringSmart(pageUrl, pageHeaders)
        if (page != null) {
            val uuid = Regex("""dataraid\.cc/videos/embed/([A-Za-z0-9-]{6,60})""")
                .find(page)?.groupValues?.get(1)
            if (uuid != null) {
                val api = runCatching {
                    HikariNet.getStringSmart(
                        "$PT/api/v1/videos/$uuid",
                        mapOf("Accept" to "application/json"),
                    )
                }.getOrNull()
                val obj = runCatching { api?.let { JSONObject(it) } }.getOrNull()
                val streams = if (obj != null) peertubeStreams(obj, pageUrl) else emptyList()
                if (streams.isNotEmpty()) return streams
            }
        }
        // Fallback: the PeerTube iframe fires direct .m3u8 requests (no prerolls
        // on this self-hosted instance), so first-capture is the feature here.
        val capture = Regex("""https?://[^"'\s<>]+\.(?:m3u8|mp4)[^"'\s<>]*""")
        val found = runCatching {
            HikariNet.resolveWithWebView(pageUrl, capture, timeoutMs = 45_000)
        }.getOrDefault(emptyList())
        return found.map { it.url }.distinct().map {
            HikariStream(
                name = if (it.contains(".m3u8")) "HLS" else "MP4",
                url = it,
                headers = mapOf("Referer" to pageUrl),
                isM3u8 = it.contains(".m3u8"),
            )
        }
    }

    // ------------------------------------------------------------------
    // PeerTube API
    // ------------------------------------------------------------------

    /** Master HLS playlist first, then per-resolution HLS, then progressive MP4s. */
    private fun peertubeStreams(obj: JSONObject, referer: String): List<HikariStream> {
        val out = ArrayList<HikariStream>()
        val headers = mapOf("Referer" to referer)
        val playlists = obj.optJSONArray("streamingPlaylists")
        if (playlists != null) {
            for (i in 0 until playlists.length()) {
                val pl = playlists.optJSONObject(i) ?: continue
                pl.optString("playlistUrl").takeIf { it.startsWith("http") }?.let {
                    out += HikariStream("HLS Auto", it, headers, isM3u8 = true)
                }
                val files = pl.optJSONArray("files")
                if (files != null) {
                    for (j in 0 until files.length()) {
                        val f = files.optJSONObject(j) ?: continue
                        val label = f.optJSONObject("resolution")?.optString("label") ?: ""
                        f.optString("playlistUrl").takeIf { it.startsWith("http") }?.let {
                            out += HikariStream(
                                name = if (label.isNotBlank()) "HLS $label" else "HLS",
                                url = it,
                                headers = headers,
                                isM3u8 = true,
                            )
                        }
                    }
                }
            }
        }
        val files = obj.optJSONArray("files")
        if (files != null) {
            for (i in 0 until files.length()) {
                val f = files.optJSONObject(i) ?: continue
                val label = f.optJSONObject("resolution")?.optString("label") ?: ""
                f.optString("fileUrl").takeIf { it.startsWith("http") }?.let {
                    out += HikariStream(
                        name = if (label.isNotBlank()) "MP4 $label" else "MP4",
                        url = it,
                        headers = headers,
                        isM3u8 = false,
                    )
                }
            }
        }
        val seen = LinkedHashSet<String>()
        return out.filter { seen.add(it.url) }
    }

    // ------------------------------------------------------------------
    // HTML helpers
    // ------------------------------------------------------------------

    /** Grid cards: `<a href="…/video/<id>-<slug>/" …>` + thumb, duration, source badge. */
    private fun parseGrid(html: String): List<HikariMedia> {
        val out = LinkedHashMap<String, HikariMedia>()
        val re = Regex("""<a[^>]*href="(https?://[^"]+/video/\d+-[^"/]*/)"[^>]*>""")
        for (m in re.findAll(html)) {
            val href = m.groupValues[1]
            if (out.containsKey(href)) continue
            val chunk = html.substring(m.range.first, minOf(m.range.first + 4000, html.length))
            val card = chunk.substringBefore("</a>")
            val img = Regex("""<img[^>]*src="(https?://[^"]+)"""").find(card)?.groupValues?.get(1)
            val model = Regex("""card-title"[^>]*>([^<]+)<""").find(card)?.groupValues?.get(1)?.trim()
            val dur = Regex("""card-duration">([^<]+)<""").find(card)?.groupValues?.get(1)?.trim()
            val srcCode = Regex("""card-src[^">]*">([^<]+)<""").find(card)?.groupValues?.get(1)?.trim()
            val ago = Regex("""card-time"[^>]*>([^<]+)<""").find(card)?.groupValues?.get(1)?.trim()
            val source = srcCode?.let { SOURCE_NAMES[it] ?: it.takeIf { s -> s.length < 12 } }
            val slug = href.substringAfter("/video/").trimEnd('/').substringAfter("-", href)
            val overview = listOfNotNull(dur?.let { "⏱ $it" }, source, ago)
                .joinToString(" · ").ifBlank { null }
            out[href] = HikariMedia(
                id = href,
                title = model?.takeIf { it.isNotBlank() } ?: slug.ifBlank { href },
                type = HikariMediaType.MOVIE,
                posterUrl = img?.takeIf { it.startsWith("http") },
                overview = overview,
                genres = listOfNotNull(source),
            )
        }
        return out.values.toList()
    }

    private fun encode(s: String): String =
        URLEncoder.encode(s, "UTF-8").replace("+", "%20")

    private suspend fun getCachedSmart(url: String): String? {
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
