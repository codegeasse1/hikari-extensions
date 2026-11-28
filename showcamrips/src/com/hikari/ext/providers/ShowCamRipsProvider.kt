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
 * ShowCamRips (showcamrips.com) — camrip archive (Chaturbate, Stripchat,
 * Camsoda).
 *
 * Server-rendered grids, no API needed:
 *  - browse: `/en/`, `/cat/en/<Female|Couple|Trans|allmodels>/`,
 *    `/site/en/<Chaturbate|Stripchat|Camsoda>/`,
 *    `/model/en/<name>/`, `/best/en/<YYYY-MM>/`, `/top/en/<topday|…>/`
 *    — pages after the first are `<base><N>-pg/`
 *  - video page: `/show-cam-sex-movies/<id>-<slug>.html` plays through
 *    `loading_video.php`; the poster is `showpicmoi.com/img/<id>.jpg`
 *  - search: `search.php?Src=<model>&lg=en`
 *
 * Streams are captured in a real WebView ([HikariNet.resolveWithWebView])
 * so the rotating player hosts work without per-host unpacking.
 */
class ShowCamRipsProvider : HikariProvider {

    override val id = "showcamrips"
    override val name = "ShowCamRips"
    override val mainUrl = "https://www.showcamrips.com"
    override val description = "Camrip archive — Chaturbate, Stripchat, Camsoda. Latest, categories, sites, models, monthly best and top videos, direct streams."
    override val version = 1
    override val tvTypes = setOf(HikariMediaType.MOVIE)

    override suspend fun getEpisodes(media: HikariMedia): List<HikariEpisode>? = null

    private val pageHeaders = mapOf(
        "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language" to "en-US,en;q=0.9",
    )

    companion object {
        private const val BASE = "https://www.showcamrips.com"
        private const val CACHE_TTL_MS = 300_000L

        private val htmlCache = HashMap<String, Pair<Long, String>>()
        private val cacheMutex = Mutex()
    }

    private data class Row(val path: String, val label: String)

    private val rows = listOf(
        Row("en/", "Latest"),
        Row("cat/en/Female/", "Female"),
        Row("cat/en/Couple/", "Couple"),
        Row("cat/en/Trans/", "Trans"),
        Row("cat/en/allmodels/", "All Models"),
        Row("site/en/Chaturbate/", "Chaturbate"),
        Row("site/en/Stripchat/", "Stripchat"),
        Row("site/en/Camsoda/", "Camsoda"),
        Row("top/en/topday/", "Top 24h"),
        Row("top/en/topweek/", "Top Week"),
        Row("top/en/topmonth/", "Top Month"),
        Row("top/en/topdayfemale/", "Top Female 24h"),
        Row("top/en/topweekfemale/", "Top Female Week"),
        Row("top/en/topdaycouple/", "Top Couple 24h"),
        Row("top/en/topweekcouple/", "Top Couple Week"),
        Row("best/en/2026-10/", "Best 2026-10"),
        Row("best/en/2026-09/", "Best 2026-09"),
        Row("best/en/2026-08/", "Best 2026-08"),
    )

    override fun catalogs(): List<HikariCatalog> = rows.mapIndexed { i, r ->
        HikariCatalog("cat_$i", r.label, HikariMediaType.MOVIE, rawType = r.path)
    }

    override suspend fun getCatalog(catalog: HikariCatalog, page: Int): List<HikariMedia> {
        val base = "$BASE/${catalog.rawType.trimStart { it == '/' }}"
        val url = if (page <= 1) base else "$base${page}-pg/"
        return parseGrid(getCached(url) ?: return emptyList())
    }

    override suspend fun search(query: String, page: Int): List<HikariMedia> {
        val q = query.trim()
        if (q.isBlank()) return emptyList()
        if (page > 5) return emptyList()
        val url = if (page <= 1) {
            "$BASE/search.php?Src=${encode(q)}&lg=en"
        } else {
            "$BASE/search.php?Src=${encode(q)}&lg=en&page=$page"
        }
        return parseGrid(getCached(url) ?: return emptyList())
    }

    override suspend fun getMeta(media: HikariMedia): HikariMedia {
        val page = getCached("$BASE/${media.id.trimStart { it == '/' }}") ?: return media
        val h1 = Regex("""<div class="h"><h1>([^<]+)</h1>""").find(page)?.groupValues?.get(1)?.trim()
        val model = Regex("""/model/en/([^/]+)/""").find(page)?.groupValues?.get(1)?.replace("_", " ")?.trim()
        val site = Regex("""/site/en/([^/]+)/""").find(page)?.groupValues?.get(1)?.trim()
        val cat = Regex("""/cat/en/([^/]+)/""").find(page)?.groupValues?.get(1)?.trim()
        val date = Regex("""Date:\s*([\d.]+)""").find(page)?.groupValues?.get(1)?.trim()
        val dur = Regex("""Duration\s*:\s*([\d:]+)""").find(page)?.groupValues?.get(1)?.trim()
        val vid = Regex("""data-id="(\d+)"""").find(page)?.groupValues?.get(1)
            ?: media.id.substringBefore("-").substringAfterLast("/").filter { it.isDigit() }
                .takeIf { it.isNotBlank() }
        val overview = listOfNotNull(model, site, cat, date, dur?.let { "⏱ $it" })
            .joinToString(" · ").ifBlank { null }
        return media.copy(
            title = h1?.takeIf { it.isNotBlank() } ?: media.title,
            posterUrl = vid?.let { "https://www.showpicmoi.com/img/$it.jpg" } ?: media.posterUrl,
            overview = overview,
        )
    }

    override suspend fun getStreams(media: HikariMedia, episode: HikariEpisode?): List<HikariStream> {
        val pageUrl = "$BASE/${media.id.trimStart { it == '/' }}"
        val page = HikariNet.getStringSmart(pageUrl, pageHeaders) ?: return emptyList()
        val iframe = Regex("""<iframe[^>]*id="videomoi"[^>]*src="([^"]+)"""").find(page)?.groupValues?.get(1)
            ?: Regex("""<iframe[^>]*src="([^"]*loading_video\.php[^"]*)"""").find(page)?.groupValues?.get(1)
        val capture = Regex("""https?://[^"'\s<>]+\.(?:m3u8|mp4)[^"'\s<>]*""")
        val found = runCatching {
            HikariNet.resolveWithWebView(pageUrl, capture, timeoutMs = 45_000)
        }.getOrDefault(emptyList())
        if (found.isNotEmpty()) {
            val ref = if (iframe?.startsWith("http") == true) iframe else pageUrl
            return found.map {
                HikariStream(
                    name = if (it.url.contains(".m3u8")) "HLS" else "MP4",
                    url = it.url,
                    headers = mapOf(
                        "Referer" to ref,
                        "User-Agent" to HikariNet.browserHeaders.getValue("User-Agent"),
                    ),
                    isM3u8 = it.url.contains(".m3u8"),
                )
            }
        }
        if (iframe.isNullOrBlank()) return emptyList()
        val iframeUrl = if (iframe.startsWith("http")) iframe else "$BASE$iframe"
        val player = HikariNet.getStringSmart(iframeUrl, pageHeaders + mapOf("Referer" to pageUrl)) ?: return emptyList()
        val urls = LinkedHashSet<String>()
        Regex("""https?://[^"'\s<>\\]+\.(?:m3u8|mp4)[^"'\s<>\\]*""").findAll(player).forEach {
            urls += it.value.replace("\\/", "/")
        }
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
        // <li id="liN"> … <a href="…/show-cam-sex-movies/<id>-<slug>.html" data-id="<id>" title="<title>">
        val re = Regex(
            """<a href="([^"]*show-cam-sex-movies/(\d+)-[^"]*\.html)"[^>]*data-id="(\d+)"[^>]*title="([^"]*)""""
        )
        for (m in re.findAll(html)) {
            val href = m.groupValues[1]
            val id = m.groupValues[2].ifBlank { m.groupValues[3] }
            if (id.isBlank()) continue
            val path = href.substringAfter("showcamrips.com/")
            val rawTitle = unescape(m.groupValues[4])
            val chunkStart = html.indexOf(m.value)
            val chunk = html.substring(chunkStart, minOf(chunkStart + 12000, html.length))
            val dur = Regex("""<span class="dur">([^<]+)</span>""").find(chunk)?.groupValues?.get(1)?.trim()
            val model = Regex("""/model/en/([^/]+)/""").find(chunk)?.groupValues?.get(1)?.replace("_", " ")?.trim()
            val site = Regex("""data-sid="([^"]+)"""").find(chunk)?.groupValues?.get(1)?.trim()
                ?: Regex("""/site/en/([^/]+)/""").find(chunk)?.groupValues?.get(1)?.trim()
            val title = rawTitle.ifBlank { listOfNotNull(model, site).joinToString(" ") }.ifBlank { "Video $id" }
            val overview = listOfNotNull(model, site, dur?.let { "⏱ $it" }).joinToString(" · ").ifBlank { null }
            out[id] = HikariMedia(
                id = path,
                title = title,
                type = HikariMediaType.MOVIE,
                posterUrl = "https://www.showpicmoi.com/img/$id.jpg",
                overview = overview,
                genres = listOfNotNull(site).filter { it.isNotBlank() },
            )
        }
        return out.values.toList()
    }

    private fun unescape(s: String): String = s
        .replace("&#x27;", "'")
        .replace("&#39;", "'")
        .replace("&quot;", "\"")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace(Regex("""\s+"""), " ")
        .trim()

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
