package com.hikari.ext.providers

import com.hikari.ext.HikariCatalog
import com.hikari.ext.HikariEpisode
import com.hikari.ext.HikariMedia
import com.hikari.ext.HikariMediaType
import com.hikari.ext.HikariNet
import com.hikari.ext.HikariProvider
import com.hikari.ext.HikariStream
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.net.HttpURLConnection
import java.net.URLEncoder
import org.json.JSONObject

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
    override val version = 2
    override val tvTypes = setOf(HikariMediaType.MOVIE)

    override suspend fun getEpisodes(media: HikariMedia): List<HikariEpisode>? = null

    private val pageHeaders = mapOf(
        "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language" to "en-US,en;q=0.9",
    )

    companion object {
        private const val BASE = "https://livecamrips.to"
        private const val CACHE_TTL_MS = 300_000L

        /** Substrings identifying VAST/preroll ad file URLs (never the feature). */
        private val AD_MARKERS = listOf(
            "vast", "ima3", "imasdk", "doubleclick", "googlesyndication",
            "googleads", "adservice", "adserver", "vasttag",
            "preroll", "midroll", "postroll",
            "juicyads", "exoclick", "adsterra", "hilltopads", "popads",
            "propeller", "trafficjunky", "clickadu", "adcash",
            "eroadvertising", "adxpansion", "tsyndicate",
        )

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
        val out = ArrayList<HikariStream>()
        val seen = LinkedHashSet<String>()
        fun add(url: String, server: String, label: String, isM3u8: Boolean, referer: String) {
            val clean = url.trim()
            if (clean.length < 12 || !seen.add(clean)) return
            out += HikariStream(
                name = "$server • $label",
                url = clean,
                headers = mapOf(
                    "Referer" to referer,
                    "User-Agent" to HikariNet.browserHeaders.getValue("User-Agent"),
                ),
                isM3u8 = isM3u8,
            )
        }
        // 1. media embedded directly in the video page.
        for (u in collectMediaUrls(page)) {
            if (!isAdUrl(u)) add(u, "Direct", if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), pageUrl)
        }
        // 2. every embedded file host, resolved statically (no playback needed).
        for ((i, src) in collectIframes(page).withIndex()) {
            val iframeUrl = resolveUrl(src, pageUrl) ?: continue
            val server = serverName(iframeUrl, i)
            for (hit in resolveServer(iframeUrl, pageUrl)) {
                add(hit.url, server, hit.label, hit.isM3u8, iframeUrl)
            }
        }
        if (out.isNotEmpty()) {
            if (out.size == 1 && !out[0].isM3u8 && out[0].name.startsWith("Dood")) {
                val d = runCatching {
                    probeMp4Duration(out[0].url, out[0].headers["Referer"] ?: "")
                }.getOrDefault(-1.0)
                if (d < 0.0 || d > 30.0) return out
            } else {
                return rankStreams(out)
            }
        }
        // 3. WebView capture, hard-bounded so a stuck player can never hang this.
        val capture = Regex("""https?://[^"'\s<>]+\.(?:m3u8|mp4)[^"'\s<>]*""")
        val found = withTimeoutOrNull(50_000) {
            runCatching {
                HikariNet.resolveWithWebView(pageUrl, capture, timeoutMs = 45_000)
            }.getOrDefault(emptyList())
        }.orEmpty().map { it.url }.distinct()
        for (u in found) {
            if (!isAdUrl(u)) add(u, "Server", if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), pageUrl)
        }
        if (out.isNotEmpty()) return rankStreams(out)
        // 4. rendered page (JS-executed player), then anything incl. ads.
        val rendered = withTimeoutOrNull(30_000) {
            runCatching { HikariNet.getStringRendered(pageUrl, 25_000) }.getOrNull()
        }
        if (!rendered.isNullOrBlank()) {
            for (u in collectMediaUrls(rendered)) {
                if (!isAdUrl(u)) add(u, "Direct", if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), pageUrl)
            }
            for ((i, src) in collectIframes(rendered).withIndex()) {
                val iframeUrl = resolveUrl(src, pageUrl) ?: continue
                val server = serverName(iframeUrl, i)
                for (hit in resolveServer(iframeUrl, pageUrl)) {
                    add(hit.url, server, hit.label, hit.isM3u8, iframeUrl)
                }
            }
            if (out.isNotEmpty()) return rankStreams(out)
        }
        for (u in pickFeatureUrls(found)) {
            add(u, "Server", if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), pageUrl)
        }
        return out
    }

    private data class Hit(val url: String, val label: String, val isM3u8: Boolean)

    /** All iframe embeds except captchas/challenge frames. */
    private fun collectIframes(html: String): List<String> {
        val out = LinkedHashSet<String>()
        Regex("""<iframe[^>]*src="([^"]+)"""").findAll(html).forEach {
            val s = it.groupValues[1].trim().replace("&amp;", "&")
            if (s.isBlank() || s.startsWith("about:") || s.startsWith("javascript:")) return@forEach
            val l = s.lowercase()
            if ("challenge-platform" in l || "turnstile" in l || "recaptcha" in l || "captcha" in l) return@forEach
            out += s
        }
        return out.toList()
    }

    private fun resolveUrl(src: String, pageUrl: String): String? {
        if (src.startsWith("http")) return src
        if (src.startsWith("//")) return "https:$src"
        if (src.startsWith("/")) return BASE + src
        return null
    }

    private fun hostOf(url: String): String =
        runCatching { java.net.URL(url).host.lowercase() }.getOrDefault("")

    private fun serverName(url: String, index: Int): String {
        val h = hostOf(url)
        return when {
            "dailymotion" in h -> "Dailymotion"
            "mixdrop" in h || "mxcontent" in h -> "MixDrop"
            "dood" in h || "playmogo" in h -> "Dood"
            "uqload" in h -> "Uqload"
            "streamtape" in h -> "Streamtape"
            "voe" in h -> "Voe"
            "filemoon" in h -> "Filemoon"
            "abstream" in h -> "Abstream"
            "mp4upload" in h -> "Mp4Upload"
            index >= 0 -> "Server ${index + 1}"
            else -> "Server"
        }
    }

    /** Direct (no-playback) stream resolution per embed host. */
    private suspend fun resolveServer(iframeUrl: String, pageUrl: String): List<Hit> {
        val host = hostOf(iframeUrl)
        if ("dailymotion" in host) {
            val id = Regex("""/video/([A-Za-z0-9]+)""").find(iframeUrl)?.groupValues?.get(1)
                ?: Regex("""[?&]video=([A-Za-z0-9]+)""").find(iframeUrl)?.groupValues?.get(1)
            if (id != null) {
                val dm = resolveDailymotion(id, iframeUrl)
                if (dm.isNotEmpty()) return dm
            }
        }
        val withRef = pageHeaders + mapOf("Referer" to pageUrl)
        val static = runCatching { HikariNet.getStringSmart(iframeUrl, withRef) }.getOrNull()
            ?: return emptyList()
        // MixDrop-family packed player (MDCore): direct file, no playback needed.
        if ("MDCore" in static) {
            val w = unpackMixdrop(static)?.let {
                Regex("""MDCore\.wurl\s*=\s*"([^"]+)"""").find(it)?.groupValues?.get(1)
            }
            if (!w.isNullOrBlank()) {
                val full = if (w.startsWith("//")) "https:$w" else w
                if (full.startsWith("http")) return listOf(Hit(full, "MP4", full.contains(".m3u8")))
            }
        }
        val urls = collectMediaUrls(static).filterNot(::isAdUrl)
        if (urls.isNotEmpty()) {
            return urls.map { Hit(it, if (it.contains(".m3u8")) "HLS" else "MP4", it.contains(".m3u8")) }
        }
        if ("dood" in host || "playmogo" in host || "abstream" in host) {
            val via = resolveDoodStatic(static, iframeUrl)
            if (via != null) return listOf(Hit(via, "MP4", false))
        }
        return emptyList()
    }

    /** Unpack the Dean-Edwards-style packer in MixDrop-family embeds. Null when absent. */
    private fun unpackMixdrop(html: String): String? {
        return try {
            val anchor = "return p}('"
            val a = html.indexOf(anchor)
            if (a < 0) return null
            // anchor includes the payload's opening quote; scan from the quote itself.
            var p = a + anchor.length - 1
            fun scanStr(from: Int): Pair<String, Int>? {
                if (from >= html.length) return null
                val q = html[from]
                if (q != '\'' && q != '"') return null
                val sb = StringBuilder()
                var i = from + 1
                while (i < html.length) {
                    val c = html[i]
                    if (c == '\\') {
                        if (i + 1 >= html.length) return null
                        sb.append(c); sb.append(html[i + 1]); i += 2; continue
                    }
                    if (c == q) return sb.toString() to (i + 1)
                    sb.append(c); i++
                }
                return null
            }
            val payloadRaw = scanStr(p) ?: return null
            p = payloadRaw.second
            if (p >= html.length || html[p] != ',') return null
            p++
            val rEnd = html.indexOf(',', p)
            if (rEnd < 0) return null
            val radix = html.substring(p, rEnd).trim().toIntOrNull() ?: return null
            p = rEnd + 1
            val cEnd = html.indexOf(',', p)
            if (cEnd < 0) return null
            val count = html.substring(p, cEnd).trim().toIntOrNull() ?: return null
            val symRaw = scanStr(cEnd + 1) ?: return null
            var body = unescJs(payloadRaw.first)
            val tab = unescJs(symRaw.first).split("|")
            for (c in count - 1 downTo 0) {
                val word = c.toString(radix)
                val rep = if (c < tab.size) tab[c] else word
                body = Regex("\\b" + Regex.escape(word) + "\\b").replace(body) { rep }
            }
            body
        } catch (e: Exception) {
            null
        }
    }

    private fun unescJs(s: String): String {
        val sb = StringBuilder()
        var i = 0
        while (i < s.length) {
            val c = s[i]
            if (c != '\\' || i + 1 >= s.length) {
                sb.append(c); i++; continue
            }
            val n = s[i + 1]
            when (n) {
                'n' -> { sb.append('\n'); i += 2 }
                'r' -> { sb.append('\r'); i += 2 }
                't' -> { sb.append('\t'); i += 2 }
                '0' -> { sb.append('\u0000'); i += 2 }
                '\'' -> { sb.append('\''); i += 2 }
                '"' -> { sb.append('"'); i += 2 }
                '\\' -> { sb.append('\\'); i += 2 }
                '/' -> { sb.append('/'); i += 2 }
                'x' -> {
                    if (i + 3 < s.length) {
                        sb.append(s.substring(i + 2, i + 4).toIntOrNull(16)?.toChar() ?: n)
                        i += 4
                    } else { sb.append(n); i += 2 }
                }
                'u' -> {
                    if (i + 5 < s.length) {
                        sb.append(s.substring(i + 2, i + 6).toIntOrNull(16)?.toChar() ?: n)
                        i += 6
                    } else { sb.append(n); i += 2 }
                }
                else -> { sb.append(n); i += 2 }
            }
        }
        return sb.toString()
    }

    /** Dailymotion player metadata API: clean progressive/HLS URLs, no ads. */
    private suspend fun resolveDailymotion(id: String, referer: String): List<Hit> {
        val meta = runCatching {
            HikariNet.getStringSmart(
                "https://www.dailymotion.com/player/metadata/video/$id",
                mapOf("Accept" to "application/json"),
            )
        }.getOrNull() ?: return emptyList()
        val obj = runCatching { JSONObject(meta) }.getOrNull() ?: return emptyList()
        val q = obj.optJSONObject("qualities") ?: return emptyList()
        val hits = ArrayList<Hit>()
        for (key in q.keys()) {
            val arr = q.optJSONArray(key) ?: continue
            for (i in 0 until arr.length()) {
                val u = arr.optJSONObject(i)?.optString("url") ?: continue
                if (!u.startsWith("http")) continue
                val label = if (key == "auto") "Auto" else "${key}p"
                hits += Hit(u, label, u.contains(".m3u8"))
                break
            }
        }
        return hits.sortedWith(
            compareBy({ it.label != "Auto" }, { -(it.label.filter { c -> c.isDigit() }.toIntOrNull() ?: 0) }),
        )
    }

    /** DoodStream static flow: /pass_md5/<token> answers with the file URL. Null when captcha-walled. */
    private suspend fun resolveDoodStatic(embedHtml: String, iframeUrl: String): String? {
        val token = Regex("""["']/pass_md5/([^"']+)""").find(embedHtml)?.groupValues?.get(1) ?: return null
        val base = iframeUrl.substringBefore("/e/")
        val ans = runCatching {
            HikariNet.getStringSmart("$base/pass_md5/$token", pageHeaders + mapOf("Referer" to iframeUrl))
        }.getOrNull() ?: return null
        return Regex("""https?://[^"'\s<>\\]+\.mp4[^"'\s<>\\]*""").find(ans)?.value?.replace("\\/", "/")
    }

    /** Every absolute .mp4/.m3u8 URL in a blob of HTML/JS. */
    private fun collectMediaUrls(html: String): List<String> {
        val out = LinkedHashSet<String>()
        Regex("""https?://[^"'\s<>\\]+\.(?:m3u8|mp4)[^"'\s<>\\]*""").findAll(html).forEach {
            out += it.value.replace("\\/", "/")
        }
        return out.toList()
    }

    /** True for VAST/preroll ad file URLs (third-party ad hosts). */
    private fun isAdUrl(url: String): Boolean {
        val u = url.lowercase()
        return AD_MARKERS.any { it in u }
    }

    /**
     * Drop ad/preroll URLs from captures. If every captured URL looks like an
     * ad (feature request never fired), keep the list as-is so the previous
     * behavior is preserved instead of returning nothing.
     */
    private fun pickFeatureUrls(urls: List<String>): List<String> {
        if (urls.isEmpty()) return emptyList()
        val content = urls.filterNot(::isAdUrl)
        return if (content.isNotEmpty()) content else urls
    }

    /**
     * Order streams so the feature wins over any leftover preroll: probe real
     * durations (HLS playlists summed, MP4 moov parsed over a ranged fetch),
     * known-long first, unknown middle, known-short last.
     */
    private suspend fun rankStreams(streams: List<HikariStream>): List<HikariStream> {
        if (streams.size <= 1) return streams
        val scored = streams.take(4).map { s ->
            val d = runCatching {
                if (s.isM3u8) probeHlsDuration(s.url, 0)
                else probeMp4Duration(s.url, s.headers["Referer"] ?: "")
            }.getOrDefault(-1.0)
            s to d
        }
        val ordered = scored.sortedWith(compareBy({ bucket(it.second) }, { -(it.second) })).map { it.first }
        return ordered + streams.drop(4)
    }

    private fun bucket(d: Double): Int = when {
        d > 30.0 -> 0
        d < 0.0 -> 1
        else -> 2
    }

    private suspend fun probeHlsDuration(url: String, depth: Int): Double {
        if (depth > 1) return -1.0
        val txt = HikariNet.getStringSmart(url, pageHeaders) ?: return -1.0
        var sum = 0.0
        var count = 0
        for (line in txt.lines()) {
            val t = line.trim()
            if (t.startsWith("#EXTINF:")) {
                t.substringAfter("#EXTINF:").substringBefore(",").toDoubleOrNull()?.let { sum += it; count++ }
            }
        }
        if (count > 0) return sum
        if ("#EXT-X-STREAM-INF" in txt) {
            val lines = txt.lines().map { it.trim() }
            for (i in lines.indices) {
                if (lines[i].startsWith("#") && i + 1 < lines.size &&
                    !lines[i + 1].startsWith("#") && lines[i + 1].isNotBlank()
                ) {
                    val variant = runCatching {
                        java.net.URL(java.net.URL(url), lines[i + 1]).toString()
                    }.getOrNull() ?: return -1.0
                    return probeHlsDuration(variant, depth + 1)
                }
            }
            val uri = Regex("""URI="([^"]+)"""").find(txt)?.groupValues?.get(1)
            if (uri != null) {
                val variant = runCatching {
                    java.net.URL(java.net.URL(url), uri).toString()
                }.getOrNull() ?: return -1.0
                return probeHlsDuration(variant, depth + 1)
            }
        }
        return -1.0
    }

    private suspend fun probeMp4Duration(url: String, referer: String): Double {
        val data = withContext(Dispatchers.IO) { rangeGet(url, referer, 0, 1_000_000) } ?: return -1.0
        return mp4Duration(data)
    }

    private fun rangeGet(url: String, referer: String, from: Long, to: Long): ByteArray? {
        return try {
            val c = java.net.URL(url).openConnection() as HttpURLConnection
            c.connectTimeout = 10_000
            c.readTimeout = 12_000
            c.setRequestProperty("Range", "bytes=$from-$to")
            c.setRequestProperty("Referer", referer)
            c.setRequestProperty("User-Agent", HikariNet.browserHeaders.getValue("User-Agent"))
            c.instanceFollowRedirects = true
            c.connect()
            val code = c.responseCode
            if (code != HttpURLConnection.HTTP_PARTIAL && code != HttpURLConnection.HTTP_OK) return null
            val cap = (to - from + 1).toInt()
            val buf = ByteArray(cap)
            var n = 0
            c.inputStream.use { ins ->
                while (n < cap) {
                    val r = ins.read(buf, n, cap - n)
                    if (r < 0) break
                    n += r
                }
            }
            c.disconnect()
            buf.copyOf(n)
        } catch (e: Exception) {
            null
        }
    }

    private fun readU32(b: ByteArray, p: Int): Long =
        ((b[p].toLong() and 0xFF) shl 24) or ((b[p + 1].toLong() and 0xFF) shl 16) or
            ((b[p + 2].toLong() and 0xFF) shl 8) or (b[p + 3].toLong() and 0xFF)

    private fun readU64(b: ByteArray, p: Int): Long =
        (readU32(b, p) shl 32) or readU32(b, p + 4)

    /** Parse mvhd duration from (the head of) an MP4 file. -1.0 when unknown. */
    private fun mp4Duration(data: ByteArray): Double {
        try {
            var pos = 0
            var guard = 0
            while (pos + 8 <= data.size && guard++ < 64) {
                var size = readU32(data, pos)
                val type = String(data, pos + 4, 4, Charsets.US_ASCII)
                var hdr = 8
                if (size == 1L) {
                    if (pos + 16 > data.size) break
                    size = readU64(data, pos + 8)
                    hdr = 16
                }
                if (size < hdr) break
                if (type == "moov") {
                    var p2 = pos.toLong() + hdr
                    val end = (pos.toLong() + size).coerceAtMost(data.size.toLong())
                    var g2 = 0
                    while (p2 + 8 <= end && g2++ < 64) {
                        val pi = p2.toInt()
                        var s2 = readU32(data, pi)
                        val t2 = String(data, pi + 4, 4, Charsets.US_ASCII)
                        var h2 = 8
                        if (s2 == 1L) {
                            if (pi + 16 > data.size) break
                            s2 = readU64(data, pi + 8)
                            h2 = 16
                        }
                        if (s2 < h2) break
                        if (t2 == "mvhd" && p2 + h2 + 20 <= end) {
                            val base = (p2 + h2).toInt()
                            val ver = data[base].toInt()
                            val (ts, dur) = if (ver == 1) {
                                readU32(data, base + 16) to readU64(data, base + 20)
                            } else {
                                readU32(data, base + 12) to readU32(data, base + 16)
                            }
                            if (ts == 0L) return -1.0
                            return dur.toDouble() / ts.toDouble()
                        }
                        p2 += s2
                    }
                    return -1.0
                }
                if (size == 0L) break
                pos = (pos.toLong() + size).coerceAtMost(data.size.toLong()).toInt()
            }
        } catch (e: Exception) {
        }
        return -1.0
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
