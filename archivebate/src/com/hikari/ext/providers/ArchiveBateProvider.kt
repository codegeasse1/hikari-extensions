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
 * ArchiveBate (archivebate.com) — webcam archive (Chaturbate, Stripchat,
 * Camsoda, BongaCams, Cam4, TikTok, Instagram, Onlyfans …) plus
 * member-uploaded community videos.
 *
 * The main archive grid is a Livewire component (skeleton HTML server-side,
 * videos load after JS runs), so platform/gender rows are fetched with
 * [HikariNet.getStringRendered] (real WebView) and fall back to the plain
 * HTTP body. Community videos (`/community/videos?page=N`) are
 * server-rendered and paginate with `?page=N`.
 *
 * Watch pages (`/u/watch/<id>`) embed the file host (playmogo/dood …) in an
 * iframe; streams are captured in a real WebView
 * ([HikariNet.resolveWithWebView]) with a direct iframe-HTML fallback.
 * The file hosts play a ~9s VAST preroll before the feature and the WebView
 * sees the ad's file request first, so captured URLs are filtered through
 * [pickFeatureUrls] (ad hosts) before being returned.
 *
 * Search scans the first pages of the community feed client-side (the site's
 * own search box is a JS bundle with no stable HTTP endpoint).
 */
class ArchiveBateProvider : HikariProvider {

    override val id = "archivebate"
    override val name = "ArchiveBate"
    override val mainUrl = "https://archivebate.com"
    override val description = "Webcam archive — Chaturbate, Stripchat, Camsoda, BongaCams and more, plus community uploads. Home rows per platform with direct streams."
    override val version = 2
    override val tvTypes = setOf(HikariMediaType.MOVIE)

    override suspend fun getEpisodes(media: HikariMedia): List<HikariEpisode>? = null

    private val pageHeaders = mapOf(
        "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language" to "en-US,en;q=0.9",
    )

    companion object {
        private const val BASE = "https://archivebate.com"
        private const val CACHE_TTL_MS = 300_000L

        /** Substrings identifying VAST/preroll ad file URLs (never the feature). */
        private val AD_MARKERS = listOf(
            "vast", "ima3", "imasdk", "doubleclick", "googlesyndication",
            "googleads", "adservice", "adserver", "vasttag",
            "preroll", "midroll", "postroll",
        )

        private val htmlCache = HashMap<String, Pair<Long, String>>()
        private val cacheMutex = Mutex()
    }

    private data class Row(val path: String, val label: String, val livewire: Boolean = false)

    // platform/<base64> + gender/<base64> slugs seen on the home page.
    private val rows = listOf(
        Row("community/videos", "Community"),
        Row("platform/Y2hhdHVyYmF0ZQ==", "Chaturbate", livewire = true),
        Row("platform/c3RyaXBjaGF0", "Stripchat", livewire = true),
        Row("platform/Y2Ftc29kYQ==", "Camsoda", livewire = true),
        Row("platform/Ym9uZ2FjYW1z", "BongaCams", livewire = true),
        Row("platform/Y2FtNA==", "Cam4", livewire = true),
        Row("platform/dGlrdG9r", "TikTok", livewire = true),
        Row("platform/aW5zdGFncmFt", "Instagram", livewire = true),
        Row("platform/b25seWZhbnM=", "Onlyfans", livewire = true),
        Row("platform/ZmFjZWJvb2s=", "Facebook", livewire = true),
        Row("platform/Y2hlcnJ5dHY=", "CherryTV", livewire = true),
        Row("platform/dHdpdGNo", "Twitch", livewire = true),
        Row("platform/eW91dHViZQ==", "YouTube", livewire = true),
        Row("gender/ZmVtYWxl", "Female", livewire = true),
        Row("gender/Y291cGxl", "Couple", livewire = true),
        Row("gender/bWFsZQ==", "Male", livewire = true),
        Row("gender/dHJhbnM=", "Trans", livewire = true),
    )

    override fun catalogs(): List<HikariCatalog> = rows.mapIndexed { i, r ->
        HikariCatalog("cat_$i", r.label, HikariMediaType.MOVIE, rawType = r.path)
    }

    private fun isCommunity(path: String) = path.startsWith("community/")

    override suspend fun getCatalog(catalog: HikariCatalog, page: Int): List<HikariMedia> {
        val path = catalog.rawType.trim().trim { it == '/' }
        if (path.isBlank()) return emptyList()
        return if (isCommunity(path)) {
            val url = if (page <= 1) "$BASE/$path" else "$BASE/$path?page=$page"
            parseCommunity(getCachedSmart(url) ?: return emptyList())
        } else {
            val url = if (page <= 1) "$BASE/$path" else "$BASE/$path?page=$page"
            // Livewire grid: rendered WebView HTML first, plain body fallback.
            val rendered = runCatching { HikariNet.getStringRendered(url, 25_000) }.getOrNull()
            val grid = parseGeneric(rendered ?: "")
            if (grid.isNotEmpty()) grid.takeIf { page <= 1 } ?: grid
            else parseGeneric(getCachedSmart(url) ?: return emptyList()).ifEmpty {
                parseCommunity(getCachedSmart(url) ?: return emptyList())
            }
        }
    }

    override suspend fun search(query: String, page: Int): List<HikariMedia> {
        val q = query.trim().lowercase()
        if (q.isBlank()) return emptyList()
        if (page > 2) return emptyList()
        // No stable search endpoint: scan the community feed and filter.
        val out = LinkedHashMap<String, HikariMedia>()
        val pages = if (page <= 1) listOf(1, 2, 3) else listOf(page + 2)
        for (p in pages) {
            val url = if (p <= 1) "$BASE/community/videos" else "$BASE/community/videos?page=$p"
            val list = parseCommunity(getCachedSmart(url) ?: continue)
            for (m in list) {
                if (m.title.lowercase().contains(q) || (m.overview?.lowercase()?.contains(q) == true)) {
                    out[m.id] = m
                }
            }
            if (out.size >= 60) break
        }
        return out.values.take(60)
    }

    override suspend fun getMeta(media: HikariMedia): HikariMedia {
        val page = getCachedSmart("$BASE/${media.id.trimStart { it == '/' }}") ?: return media
        val title = Regex("""<title>([^<]+)</title>""").find(page)?.groupValues?.get(1)
            ?.replace(Regex("""\s*-\s*Archivebate\s*$"""), "")?.trim()
            ?.takeIf { it.isNotBlank() }
        val poster = Regex("""background-image:\s*url\(['"]?([^'")]+)""").find(page)?.groupValues?.get(1)
            ?: Regex("""<meta[^>]*property="og:image"[^>]*content="([^"]+)"""").find(page)?.groupValues?.get(1)
        return media.copy(
            title = title ?: media.title,
            posterUrl = poster?.takeIf { it.startsWith("http") } ?: media.posterUrl,
        )
    }

    override suspend fun getStreams(media: HikariMedia, episode: HikariEpisode?): List<HikariStream> {
        val pageUrl = "$BASE/${media.id.trimStart { it == '/' }}"
        val page = HikariNet.getStringSmart(pageUrl, pageHeaders) ?: return emptyList()
        val iframe = Regex("""<iframe[^>]*src="([^"]*(?:playmogo|dood|stream|embed|video|uqload|abstream)[^"]*)"""")
            .find(page)?.groupValues?.get(1)
            ?: Regex("""<iframe[^>]*src="([^"]+)"""").find(page)?.groupValues?.get(1)
        val ref = if (iframe?.startsWith("http") == true) iframe else pageUrl
        val capture = Regex("""https?://[^"'\s<>]+\.(?:m3u8|mp4)[^"'\s<>]*""")
        // Capture for a full minute: the ~9s preroll fires first, the feature's
        // own file request only fires after it, then ad URLs are filtered out.
        val found = runCatching {
            HikariNet.resolveWithWebView(pageUrl, capture, timeoutMs = 60_000)
        }.getOrDefault(emptyList()).map { it.url }.distinct()
        val real = pickFeatureUrls(found)
        if (real.isNotEmpty()) {
            return real.map { toStream(it, ref) }
        }
        if (iframe.isNullOrBlank()) return emptyList()
        val iframeUrl = if (iframe.startsWith("http")) iframe else "$BASE$iframe"
        val player = HikariNet.getStringSmart(iframeUrl, pageHeaders + mapOf("Referer" to pageUrl)) ?: return emptyList()
        val urls = LinkedHashSet<String>()
        Regex("""https?://[^"'\s<>\\]+\.(?:m3u8|mp4)[^"'\s<>\\]*""").findAll(player).forEach {
            urls += it.value.replace("\\/", "/")
        }
        return pickFeatureUrls(urls.toList()).map { toStream(it, iframeUrl) }
    }

    private fun toStream(url: String, referer: String) = HikariStream(
        name = if (url.contains(".m3u8")) "HLS" else "MP4",
        url = url,
        headers = mapOf(
            "Referer" to referer,
            "User-Agent" to HikariNet.browserHeaders.getValue("User-Agent"),
        ),
        isM3u8 = url.contains(".m3u8"),
    )

    /** True for VAST/preroll ad file URLs (third-party ad hosts). */
    private fun isAdUrl(url: String): Boolean {
        val u = url.lowercase()
        return AD_MARKERS.any { it in u }
    }

    /**
     * Drop ad/preroll URLs from WebView captures. If every captured URL looks
     * like an ad (feature request never fired), keep the list as-is so the
     * previous behavior is preserved instead of returning nothing.
     */
    private fun pickFeatureUrls(urls: List<String>): List<String> {
        if (urls.isEmpty()) return emptyList()
        val content = urls.filterNot(::isAdUrl)
        return if (content.isNotEmpty()) content else urls
    }

    // ------------------------------------------------------------------
    // HTML helpers
    // ------------------------------------------------------------------

    /** Server-rendered community cards: `<a href="…/u/watch/<id>">` + splash. */
    private fun parseCommunity(html: String): List<HikariMedia> {
        val out = LinkedHashMap<String, HikariMedia>()
        val sections = html.split("community-video-card")
        for (i in 1 until sections.size) {
            val c = sections[i]
            val href = Regex("""href="([^"]*/u/watch/(\d+)[^"]*)"""").find(c) ?: continue
            val id = href.groupValues[2]
            if (id.isBlank()) continue
            val label = Regex("""aria-label="Watch ([^"]+)"""").find(c)?.groupValues?.get(1)?.trim()
            val linkTitle = Regex("""<a href="[^"]*/u/watch/\d+"[^>]*>([^<]{1,120})</a>""").find(c)?.groupValues?.get(1)?.trim()
            val splash = Regex("""background-image:\s*url\(['"]?([^'")]+)""").find(c)?.groupValues?.get(1)
                ?: Regex("""<img[^>]*src="(https?://[^"]+)"""").find(c)?.groupValues?.get(1)
            val dur = Regex("""(\d{1,3}:\d{2}(?::\d{2})?)\s*</span>""").find(c)?.groupValues?.get(1)?.trim()
            val meta = Regex("""<p>\s*([^<]*?)\s*</p>""").find(c)?.groupValues?.get(1)
                ?.let { it.replace(Regex("""\s+"""), " ").trim() }
            val title = label?.takeIf { it.isNotBlank() } ?: linkTitle?.takeIf { it.isNotBlank() } ?: "Video $id"
            val overview = listOfNotNull(meta?.ifBlank { null }, dur?.let { "⏱ $it" })
                .joinToString(" · ").ifBlank { null }
            val platform = meta?.substringAfter("·", "")?.trim()?.takeIf { it.isNotBlank() }
            out["u/watch/$id"] = HikariMedia(
                id = "u/watch/$id",
                title = title,
                type = HikariMediaType.MOVIE,
                posterUrl = splash?.takeIf { it.startsWith("http") },
                overview = overview,
                genres = listOfNotNull(platform).filter { it.isNotBlank() && it.length < 30 },
            )
        }
        if (out.isEmpty()) return parseGeneric(html)
        return out.values.toList()
    }

    /** Generic Livewire/SSR grid: any watch/video link with nearby art. */
    private fun parseGeneric(html: String): List<HikariMedia> {
        if (html.isBlank()) return emptyList()
        // Prefer community parser when those cards exist.
        if (html.contains("community-video-card")) return parseCommunity(html)
        val out = LinkedHashMap<String, HikariMedia>()
        val re = Regex("""<a[^>]*href="([^"]*(?:/u/watch/\d+|/watch/\d+|/video/[^"]*|/play/[^"]*)[^"]*)"[^>]*>""")
        for (m in re.findAll(html)) {
            val href = m.groupValues[1]
            if (href.contains("/community/videos")) continue
            val idNum = Regex("""/(?:u/watch|watch)/(\d+)""").find(href)?.groupValues?.get(1)
            val key = when {
                href.startsWith("http") -> href.substringAfter("archivebate.com/").substringBefore("?")
                href.startsWith("/") -> href.substring(1).substringBefore("?")
                else -> href.substringBefore("?")
            }
            if (key.isBlank()) continue
            val start = html.indexOf(m.value)
            val chunk = html.substring(start, minOf(start + 6000, html.length))
            val label = Regex("""aria-label="([^"]+)"""").find(chunk)?.groupValues?.get(1)
                ?.removePrefix("Watch ")?.trim()
            val splash = Regex("""background-image:\s*url\(['"]?([^'")]+)""").find(chunk)?.groupValues?.get(1)
                ?: Regex("""(?:src|poster)="((?:https?:)?//[^"]+)"""").find(chunk)?.groupValues?.get(1)
                    ?.let { if (it.startsWith("//")) "https:$it" else it }
            val dur = Regex("""(\d{1,3}:\d{2}(?::\d{2})?)""").find(chunk)?.groupValues?.get(1)
            val title = label?.takeIf { it.isNotBlank() } ?: idNum?.let { "Video $it" } ?: key.substringAfterLast("/")
            if (out.containsKey(key)) continue
            out[key] = HikariMedia(
                id = key,
                title = title,
                type = HikariMediaType.MOVIE,
                posterUrl = splash?.takeIf { it.startsWith("http") && !it.contains("logo") && !it.contains("rta") },
                overview = dur?.let { "⏱ $it" },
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
