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
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URI
import java.net.URLEncoder

/**
 * ArchiveBate (archivebate.com) — webcam archive (Chaturbate, Stripchat,
 * Camsoda, BongaCams, Cam4, TikTok, Instagram, Onlyfans …) plus
 * member-uploaded community videos.
 */
class ArchiveBateProvider : HikariProvider {

    override val id = "archivebate"
    override val name = "ArchiveBate"
    override val mainUrl = "https://archivebate.com"
    override val description = "Webcam archive — Chaturbate, Stripchat, Camsoda, BongaCams and more, plus community uploads. Home rows per platform with direct streams."
    override val version = 7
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
            "juicyads", "exoclick", "adsterra", "hilltopads", "popads",
            "propeller", "trafficjunky", "clickadu", "adcash",
            "eroadvertising", "adxpansion", "tsyndicate",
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

    private fun fullUrlForId(id: String): String {
        val raw = id.trim()
        if (raw.startsWith("http://", ignoreCase = true) || raw.startsWith("https://", ignoreCase = true)) {
            return raw
        }
        return "$BASE/${raw.trimStart { it == '/' }}"
    }

    override suspend fun getCatalog(catalog: HikariCatalog, page: Int): List<HikariMedia> {
        val path = catalog.rawType.trim().trim { it == '/' }
        if (path.isBlank()) return emptyList()
        return if (isCommunity(path)) {
            val url = if (page <= 1) "$BASE/$path" else "$BASE/$path?page=$page"
            parseCommunity(getCachedSmart(url) ?: return emptyList())
        } else {
            // Livewire platform/gender grids render page 1 via JS and do not paginate with ?page=N.
            if (page > 1) return emptyList()
            val url = "$BASE/$path"
            val rendered = withTimeoutOrNull(18_000) {
                runCatching { HikariNet.getStringRendered(url, 16_000) }.getOrNull()
            }
            val grid = parseGeneric(rendered ?: "")
            if (grid.isNotEmpty()) grid
            else parseGeneric(getCachedSmart(url) ?: return emptyList()).ifEmpty {
                parseCommunity(getCachedSmart(url) ?: return emptyList())
            }
        }
    }

    override suspend fun search(query: String, page: Int): List<HikariMedia> {
        val q = query.trim()
        if (q.isBlank() || page > 5) return emptyList()
        // 1. the site's own model index: /api/v1/search -> profile pages -> videos.
        if (q.length >= 3 && page <= 2) {
            val api = runCatching {
                HikariNet.getStringSmart(
                    "$BASE/api/v1/search?query=${encode(q)}",
                    pageHeaders + mapOf(
                        "Accept" to "application/json",
                        "X-Requested-With" to "XMLHttpRequest",
                        "Referer" to "$BASE/",
                    ),
                )
            }.getOrNull()
            if (api != null && "\"username\"" in api) {
                val users = Regex(""""username"\s*:\s*"([^"]+)"""")
                    .findAll(api).map { it.groupValues[1].trim() }
                    .filter { it.isNotBlank() }.distinct().take(8).toList()
                val out = LinkedHashMap<String, HikariMedia>()
                for (u in users) {
                    val purl = "$BASE/profile/${encode(u)}"
                    val p = HikariNet.getStringSmart(purl, pageHeaders)
                        ?: withTimeoutOrNull(14_000) {
                            runCatching { HikariNet.getStringRendered(purl, 12_000) }.getOrNull()
                        }
                        ?: continue
                    for (m in parseCommunity(p)) out[m.id] = m
                    if (out.size >= 60) break
                }
                if (out.isNotEmpty()) return out.values.take(60)
            }
        }
        // 2. fallback: scan recent community uploads (server-rendered).
        val ql = q.lowercase()
        val out = LinkedHashMap<String, HikariMedia>()
        val pages = listOf((page - 1) * 2 + 1, (page - 1) * 2 + 2)
        for (p in pages) {
            val url = if (p <= 1) "$BASE/community/videos" else "$BASE/community/videos?page=$p"
            val list = parseCommunity(getCachedSmart(url) ?: continue)
            for (m in list) {
                if (m.title.lowercase().contains(ql) || (m.overview?.lowercase()?.contains(ql) == true)) {
                    out[m.id] = m
                }
            }
            if (out.size >= 60) break
        }
        return out.values.take(60)
    }

    override suspend fun getMeta(media: HikariMedia): HikariMedia {
        val page = getCachedSmart(fullUrlForId(media.id)) ?: return media
        val title = Regex("""<title>([^<]+)</title>""").find(page)?.groupValues?.get(1)
            ?.replace(Regex("""\s*-\s*Archivebate\s*$""", RegexOption.IGNORE_CASE), "")?.trim()
            ?.takeIf { it.isNotBlank() }
        val poster = Regex("""background-image:\s*url\(['"]?([^'")]+)""").find(page)?.groupValues?.get(1)
            ?: Regex("""<meta[^>]*property="og:image"[^>]*content="([^"]+)"""").find(page)?.groupValues?.get(1)
        return media.copy(
            title = title ?: media.title,
            posterUrl = poster?.takeIf { it.startsWith("http") } ?: media.posterUrl,
        )
    }

    override suspend fun getStreams(media: HikariMedia, episode: HikariEpisode?): List<HikariStream> {
        val pageUrl = fullUrlForId(media.id)
        // Static page first; only invoke rendered DOM when neither an iframe nor a direct stream is present.
        var html = HikariNet.getStringSmart(pageUrl, pageHeaders)
        if (html == null || (!html.contains("<iframe", ignoreCase = true) && collectMediaUrls(html).isEmpty())) {
            html = withTimeoutOrNull(14_000) {
                runCatching { HikariNet.getStringRendered(pageUrl, 12_000) }.getOrNull()
            } ?: html
        }
        if (html.isNullOrBlank()) return emptyList()
        val out = ArrayList<HikariStream>()
        val seen = LinkedHashSet<String>()
        fun add(url: String, server: String, label: String, isM3u8: Boolean, referer: String) {
            val clean = url.trim()
            if (clean.length < 12 || isAdUrl(clean) || !seen.add(clean)) return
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
        // 1. media embedded directly in the watch page.
        for (u in collectMediaUrls(html)) {
            add(u, "Direct", if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), pageUrl)
        }
        // 2. embedded servers (Dood, Dailymotion, MixDrop, Uqload, …), static first.
        val tried = LinkedHashSet<String>()
        for ((i, src) in collectIframes(html).withIndex()) {
            val iframeUrl = resolveUrl(src, pageUrl) ?: continue
            tried += iframeUrl
            val server = serverName(iframeUrl, i)
            for (hit in resolveServer(iframeUrl, pageUrl)) {
                add(hit.url, server, hit.label, hit.isM3u8, iframeUrl)
            }
        }
        if (out.isNotEmpty()) {
            // Single Dood hit: make sure it is not just a <30s preroll clip.
            if (out.size == 1 && !out[0].isM3u8 && out[0].name.startsWith("Dood")) {
                val d = withTimeoutOrNull(5_000) {
                    runCatching { probeMp4Duration(out[0].url, out[0].headers["Referer"] ?: "") }.getOrDefault(-1.0)
                } ?: -1.0
                if (d < 0.0 || d > 30.0) return out
            } else {
                return rankStreams(out)
            }
        }
        // 3. the site's Download button chain (bounded cleanly to 12s).
        val chain = withTimeoutOrNull(12_000) { resolveDownloadChain(html, pageUrl, media) }.orEmpty()
        for (u in chain) {
            add(u, "Server", if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), pageUrl)
        }
        if (out.isNotEmpty()) return rankStreams(out)

        // 4. Dood-family JS embed capture (bounded to 14s on the first Dood-family embed).
        val capture = Regex("""https?://[^"'\s<>]+\.(?:m3u8|mp4)[^"'\s<>]*""", RegexOption.IGNORE_CASE)
        val doodRe = Regex("dood|playmogo|dsvplay|abstream|dsplayer|doodstream|doodre")
        val clickNudgeJs =
            "(function(){function go(){try{document.querySelectorAll('video').forEach(function(v){v.muted=true;var p=v.play();if(p&&p.catch)p.catch(function(){});});}catch(e){}try{['.vjs-big-play-button','.jw-icon-display','.plyr__control--overlaid','.play-button','#play','.btn-play','[aria-label=\"Play\"]'].forEach(function(s){var b=document.querySelector(s);if(b)b.click();});}catch(e){}}go();var t=setInterval(go,1500);setTimeout(function(){clearInterval(t);},11000);})();"
        for (frame in tried.filter { doodRe.containsMatchIn(hostOf(it)) }.take(1)) {
            val hits = withTimeoutOrNull(14_000) {
                runCatching {
                    HikariNet.resolveWithWebView(
                        frame,
                        capture,
                        timeoutMs = 12_000,
                        script = clickNudgeJs,
                    )
                }.getOrDefault(emptyList())
            }.orEmpty()
            for (h in hits) {
                val u = h.url
                add(u, serverName(frame, 0), if (u.contains(".m3u8")) "HLS" else "MP4", u.contains(".m3u8"), frame)
            }
            if (out.isNotEmpty()) return rankStreams(out)
        }

        // 5. Return emptyList() instead of returning a fake externalUrl entry so Hikari's
        // built-in HeadlessCapture sniffer (with full iframe + ad-block + header support) runs.
        return emptyList()
    }

    private data class Hit(val url: String, val label: String, val isM3u8: Boolean)

    /** All iframe embeds except captchas/challenge frames (handles single/double quotes and lazy attrs). */
    private fun collectIframes(html: String): List<String> {
        val out = LinkedHashSet<String>()
        Regex("""<iframe[^>]+(?:src|data-src|data-lazy-src|data-url)\s*=\s*["']([^"']+)["']""", RegexOption.IGNORE_CASE)
            .findAll(html).forEach {
                val s = it.groupValues[1].trim().replace("&amp;", "&")
                if (s.isBlank() || s.startsWith("about:", true) || s.startsWith("javascript:", true)) return@forEach
                val l = s.lowercase()
                if ("challenge-platform" in l || "turnstile" in l || "recaptcha" in l || "hcaptcha" in l || "captcha" in l) return@forEach
                out += s
            }
        return out.toList()
    }

    private fun resolveUrl(src: String, pageUrl: String): String? {
        val s = src.trim()
        if (s.isBlank()) return null
        if (s.startsWith("http://", true) || s.startsWith("https://", true)) return s
        if (s.startsWith("//")) return "https:$s"
        if (s.startsWith("/")) return BASE + s
        return runCatching { URI(pageUrl).resolve(s).toString() }.getOrNull()
    }

    private fun hostOf(url: String): String =
        runCatching { URI(url).host?.lowercase() ?: "" }.getOrDefault("")

    private fun serverName(url: String, index: Int): String {
        val h = hostOf(url)
        return when {
            "dailymotion" in h -> "Dailymotion"
            "mixdrop" in h || "mxdrop" in h || "mxcontent" in h -> "MixDrop"
            "dood" in h || "playmogo" in h || "dsvplay" in h || "dsplayer" in h -> "Dood"
            "uqload" in h -> "Uqload"
            "streamtape" in h -> "Streamtape"
            "voe" in h -> "Voe"
            "filemoon" in h -> "Filemoon"
            "mp4upload" in h -> "Mp4Upload"
            "abstream" in h -> "Abstream"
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
        val static = withTimeoutOrNull(8_000) {
            runCatching { HikariNet.getStringSmart(iframeUrl, withRef) }.getOrNull()
        }
        if (static != null) {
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
            if ("dood" in host || "playmogo" in host || "abstream" in host || "dsvplay" in host) {
                val via = resolveDoodStatic(static, iframeUrl)
                if (via != null) return listOf(Hit(via, "MP4", false))
            }
        }
        return emptyList()
    }

    /** Dailymotion player metadata API: clean progressive/HLS URLs, no ads. */
    private suspend fun resolveDailymotion(id: String, referer: String): List<Hit> {
        val meta = runCatching {
            HikariNet.getStringSmart(
                "https://www.dailymotion.com/player/metadata/video/$id",
                mapOf("Accept" to "application/json", "Referer" to referer),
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
        val base = runCatching { URI(iframeUrl).let { "${it.scheme}://${it.authority}" } }.getOrNull()
            ?: iframeUrl.substringBefore("/e/")
        val ans = withTimeoutOrNull(6_000) {
            runCatching {
                HikariNet.getStringSmart("$base/pass_md5/$token", pageHeaders + mapOf("Referer" to iframeUrl))
            }.getOrNull()
        } ?: return null
        return Regex("""https?://[^"'\s<>\\]+\.(?:mp4|m3u8)[^"'\s<>\\]*""").find(ans)?.value?.replace("\\/", "/")
    }

    /** Unpack the Dean-Edwards-style packer in MixDrop-family embeds. Null when absent. */
    private fun unpackMixdrop(html: String): String? {
        return try {
            val anchor = "return p}('"
            val a = html.indexOf(anchor)
            if (a < 0) return null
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

    /** Order streams so the feature wins over any leftover preroll. */
    private suspend fun rankStreams(streams: List<HikariStream>): List<HikariStream> {
        if (streams.size <= 1) return streams
        val scored = streams.take(4).map { s ->
            val d = withTimeoutOrNull(5_000) {
                runCatching {
                    if (s.isM3u8) probeHlsDuration(s.url, 0)
                    else probeMp4Duration(s.url, s.headers["Referer"] ?: "")
                }.getOrDefault(-1.0)
            } ?: -1.0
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
                        URI(url).resolve(lines[i + 1]).toString()
                    }.getOrNull() ?: return -1.0
                    return probeHlsDuration(variant, depth + 1)
                }
            }
            val uri = Regex("""URI="([^"]+)"""").find(txt)?.groupValues?.get(1)
            if (uri != null) {
                val variant = runCatching { URI(url).resolve(uri).toString() }.getOrNull() ?: return -1.0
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
            c.connectTimeout = 6_000
            c.readTimeout = 6_000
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
    // Download-button chain
    // ------------------------------------------------------------------

    private data class Landing(val url: String, val code: Int, val contentType: String, val disposition: String)

    private suspend fun resolveDownloadChain(html: String, pageUrl: String, media: HikariMedia): List<String> {
        val out = ArrayList<String>()
        var dl: String? = Regex("""href="([^"]*?/download[^"]*)"""", RegexOption.IGNORE_CASE)
            .findAll(html)
            .map { it.groupValues[1].replace("&amp;", "&").trim() }
            .firstOrNull { it.isNotBlank() && !it.startsWith("#") && !it.startsWith("javascript:", ignoreCase = true) }
            ?.let { resolveUrl(it, pageUrl) }
        val cleanId = media.id.trim().trimStart('/')
        if (dl == null && (cleanId.startsWith("u/watch/") || "/u/watch/" in pageUrl)) {
            dl = pageUrl.trimEnd('/') + "/download"
        }
        if (dl == null) return emptyList()
        val landing = resolveHeadersOnly(dl, pageUrl) ?: return emptyList()
        if (isMediaLanding(landing.url, landing.contentType, landing.disposition)) {
            return listOf(landing.url)
        }
        if (landing.code in 200..299 &&
            (landing.contentType.contains("html", ignoreCase = true) || landing.contentType.isBlank())
        ) {
            val d = withTimeoutOrNull(6_000) {
                runCatching {
                    HikariNet.getStringSmart(landing.url, pageHeaders + mapOf("Referer" to pageUrl))
                }.getOrNull()
            }
            if (!d.isNullOrBlank()) {
                out += collectMediaUrls(d).filterNot(::isAdUrl)
                redirectTarget(d, landing.url)?.let { rt ->
                    val land2 = resolveHeadersOnly(rt, landing.url)
                    if (land2 != null && isMediaLanding(land2.url, land2.contentType, land2.disposition)) {
                        out += land2.url
                    }
                }
            }
        }
        return out.distinct()
    }

    private suspend fun resolveHeadersOnly(startUrl: String, referer: String): Landing? {
        var cur = startUrl
        var hops = 0
        while (hops++ < 4) {
            val conn = runCatching {
                (java.net.URL(cur).openConnection() as HttpURLConnection).apply {
                    instanceFollowRedirects = false
                    connectTimeout = 5_000
                    readTimeout = 5_000
                    setRequestProperty("Range", "bytes=0-0")
                    setRequestProperty("Referer", referer)
                    setRequestProperty("User-Agent", HikariNet.browserHeaders.getValue("User-Agent"))
                }
            }.getOrNull() ?: return null
            try {
                val code = withContext(Dispatchers.IO) {
                    runCatching { conn.responseCode }.getOrDefault(-1)
                }
                if (code == 301 || code == 302 || code == 303 || code == 307 || code == 308) {
                    val loc = conn.headerFields.entries.firstOrNull {
                        it.key?.equals("Location", ignoreCase = true) == true
                    }?.value?.firstOrNull()?.trim()
                    if (loc.isNullOrBlank()) return Landing(cur, code, "", "")
                    val next = runCatching { URI(cur).resolve(loc).toString() }.getOrDefault(loc)
                    if (next == cur) return Landing(cur, code, "", "")
                    cur = next
                    continue
                }
                val ct = conn.headerFields.entries.firstOrNull {
                    it.key?.equals("Content-Type", ignoreCase = true) == true
                }?.value?.firstOrNull().orEmpty()
                val cd = conn.headerFields.entries.firstOrNull {
                    it.key?.equals("Content-Disposition", ignoreCase = true) == true
                }?.value?.firstOrNull().orEmpty()
                return Landing(cur, code, ct, cd)
            } catch (e: Exception) {
                return null
            } finally {
                runCatching { conn.disconnect() }
            }
        }
        return Landing(cur, 0, "", "")
    }

    private fun isMediaLanding(url: String, contentType: String, disposition: String): Boolean {
        val ct = contentType.lowercase().substringBefore(";").trim()
        if (ct.startsWith("video/") || ct == "application/octet-stream" || ct == "binary/octet-stream") return true
        val cd = disposition.lowercase()
        if ("attachment" in cd) return true
        if ("filename" in cd && (".mp4" in cd || ".mkv" in cd || ".m3u8" in cd || ".mov" in cd)) return true
        val path = url.lowercase().substringBefore("?").substringBefore("#")
        if (Regex("""\.(mp4|m3u8|mkv|mov|avi|webm|m4v|ts)$""").containsMatchIn(path)) return true
        return false
    }

    private fun redirectTarget(html: String, base: String): String? {
        Regex(
            """<meta[^>]*http-equiv=["']?refresh["']?[^>]*content=["']?\d+\s*;\s*url=([^"'>\s]+)""",
            RegexOption.IGNORE_CASE,
        ).find(html)?.let { return absUrl(it.groupValues[1], base) }
        Regex("""(?:window\.)?location\s*(?:\.href)?\s*=\s*["'](https?://[^"']+)["']""")
            .find(html)?.let {
                val u = it.groupValues[1]
                if (!isAdUrl(u)) return u
            }
        Regex("""location\.(?:replace|assign)\(\s*["']([^"']+)["']""")
            .find(html)?.let {
                val u = absUrl(it.groupValues[1], base)
                if (u != null && !isAdUrl(u)) return u
            }
        return null
    }

    private fun absUrl(u: String, base: String): String? {
        val t = u.trim().replace("&amp;", "&")
        if (t.isBlank() || t.startsWith("#") || t.startsWith("javascript:", ignoreCase = true)) return null
        if (t.startsWith("http")) return t
        return runCatching { URI(base).resolve(t).toString() }.getOrNull()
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
        if (html.contains("community-video-card")) return parseCommunity(html)
        val out = LinkedHashMap<String, HikariMedia>()
        val re = Regex("""<a[^>]*href="([^"]*(?:/u/watch/\d+|/watch/\d+|/video/[^"]*|/play/[^"]*)[^"]*)"[^>]*>""")
        for (m in re.findAll(html)) {
            val href = m.groupValues[1]
            if (href.contains("/community/videos")) continue
            val idNum = Regex("""/(?:u/watch|watch)/(\d+)""").find(href)?.groupValues?.get(1)
            val key = when {
                href.startsWith("http", true) ->
                    runCatching { URI(href).path?.trimStart('/') }.getOrNull()?.takeIf { it.isNotBlank() }
                        ?: href.substringAfter("://").substringAfter("/").substringBefore("?")
                href.startsWith("/") -> href.substring(1).substringBefore("?")
                else -> href.substringBefore("?")
            }.trimStart('/')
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
