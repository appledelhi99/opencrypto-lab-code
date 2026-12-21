import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * OpenCrypto Lab v0.1-EXP (UNVALIDATED EXPERIMENTAL strategies A, B, C; paper only) - HourlyCheck v0.2, the check at the start of every hourly run.
 * 1) BTC trend filter A1 (BTC close > 1,200-hour average); 2) a survey of the whole universe with the same eligibility and breakout
 * rules as LiveScanner (counts only - it never trades); 3) the text of the hourly status push (one line, about 200 characters).
 * v0.2 (2026-12-21; no rule, limit or decision changed): writes breakouts blocked by the BTC filter to ./watchlist.add.csv (LiveScanner's
 * WATCHLIST row format plus liquidity and modelled cost), records run metrics in ./run-metrics.add.csv (requests, failures, missing
 * candles, data freshness, timing), stays under 80% of Binance's request-weight limit, and refuses any candle not closed before the
 * decision time (the request endTime is hh:59:59.999 because Binance filters on candle OPEN time).
 * Prints line 1: state and counts; line 2: a market-scans row for a light hour (12 fields; the run appends the push time);
 * line 3: the push for a light hour; line 4: the push template for a full hour (also saved as ./push-template.txt);
 * line 5: the run-metrics row (the run replaces PUSHED and RECORDED with times).
 * Exit code 2 = data problem. Optional argument asOfBarOpen (e.g. 2026-12-21T02:00Z) is for verification only.
 * Mode "fill <outDir>": prints the full-hour push from ./push-template.txt and LiveScanner's summary.txt and notify.txt (no network).
 */
public class HourlyCheck {
    static final String VERSION = "HourlyCheck v0.2", API = "https://data-api.binance.vision/api/v3/";
    static final long H = 3_600_000L;
    static final double MIN_ADV = 5e6, COST_NOTIONAL = 2000;
    static final int[] N = {55, 55, 10};
    static final double[] Z = {2, 3, 3};
    static final String[] RULE = {"A", "B", "C"};
    static final Set<String> EXCL = Set.of("BULL", "BEAR", "ETHBULL", "ETHBEAR", "EOSBULL", "EOSBEAR", "XRPBULL", "XRPBEAR", "BNBBULL", "BNBBEAR",
            "AEUR", "AUD", "BFUSD", "BKRW", "BUSD", "DAI", "EUR", "EURI", "FDUSD", "GBP", "PAX", "RLUSD", "RWUSD", "SUSD", "TUSD", "USD1", "USDC", "USDE",
            "USDP", "USDS", "USDSB", "USDSOLD", "UST", "USTC", "XUSD", "PAXG", "XAUT", "WBTC", "WBETH", "BETH", "BNSOL");
    static final HttpClient HC = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build();
    static final List<String> ERR = Collections.synchronizedList(new ArrayList<>());
    // run metrics
    static final AtomicInteger REQ = new AtomicInteger(), BADRESP = new AtomicInteger(), FAILED = new AtomicInteger(), R429 = new AtomicInteger(),
            R418 = new AtomicInteger(), MAXW = new AtomicInteger(), REFUSED = new AtomicInteger();
    static volatile int lastW = 0; static volatile boolean banned = false;
    static int WEIGHT_SOFT = 4800; // 80% of Binance's 6,000 request weight per minute (env HC_WEIGHT_SOFT for tests only)

    static final class J { // minimal JSON parser (same as LiveScanner)
        final String s; int i;
        J(String s) { this.s = s; }
        static Object parse(String s) { return new J(s).val(); }
        void ws() { while (i < s.length() && s.charAt(i) <= ' ') i++; }
        Object val() {
            ws(); char c = s.charAt(i);
            if (c == '{') { i++; Map<String, Object> m = new HashMap<>(); ws(); if (s.charAt(i) == '}') { i++; return m; }
                while (true) { ws(); String k = str(); ws(); i++; m.put(k, val()); ws(); if (s.charAt(i++) == ',') continue; return m; } }
            if (c == '[') { i++; List<Object> a = new ArrayList<>(); ws(); if (s.charAt(i) == ']') { i++; return a; }
                while (true) { a.add(val()); ws(); if (s.charAt(i++) == ',') continue; return a; } }
            if (c == '"') return str();
            if (s.startsWith("true", i)) { i += 4; return Boolean.TRUE; }
            if (s.startsWith("false", i)) { i += 5; return Boolean.FALSE; }
            if (s.startsWith("null", i)) { i += 4; return null; }
            int st = i; while (i < s.length() && "+-0123456789.eE".indexOf(s.charAt(i)) >= 0) i++;
            return Double.parseDouble(s.substring(st, i));
        }
        String str() {
            i++; StringBuilder b = new StringBuilder();
            while (true) { char c = s.charAt(i++); if (c == '"') return b.toString();
                if (c == '\\') { char e = s.charAt(i++); if (e == 'u') { b.append((char) Integer.parseInt(s.substring(i, i + 4), 16)); i += 4; } else b.append(e == 'n' ? '\n' : e == 't' ? '\t' : e); }
                else b.append(c); }
        }
    }
    static double d(Object o) { return o instanceof String x ? Double.parseDouble(x) : ((Double) o); }
    @SuppressWarnings("unchecked") static List<Object> L(Object o) { return (List<Object>) o; }
    @SuppressWarnings("unchecked") static Map<String, Object> M(Object o) { return (Map<String, Object>) o; }

    /** Pause every thread until the next minute window once 80% of the per-minute request weight is used. */
    static synchronized void throttle() throws InterruptedException {
        if (lastW >= WEIGHT_SOFT) { long now = System.currentTimeMillis(); Thread.sleep(60_000L - now % 60_000L + 1_000L); lastW = 0; }
    }
    static String get(String url) throws Exception {
        String last = "";
        for (int a = 0; a < 4; a++) {
            if (banned) break;
            throttle();
            HttpResponse<String> r; REQ.incrementAndGet();
            try { r = HC.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                    .header("User-Agent", "OpenCryptoResearchLab/0.2 (paper research)").GET().build(), HttpResponse.BodyHandlers.ofString());
            } catch (Exception e) { BADRESP.incrementAndGet(); last = e.getClass().getSimpleName(); Thread.sleep(1500L * (a + 1)); continue; }
            r.headers().firstValue("x-mbx-used-weight-1m").ifPresent(v -> { try { int w = Integer.parseInt(v.trim()); lastW = w; MAXW.accumulateAndGet(w, Math::max); } catch (NumberFormatException ignored) { } });
            if (r.statusCode() == 200) return r.body();
            BADRESP.incrementAndGet(); last = "HTTP " + r.statusCode();
            if (r.statusCode() == 418) { R418.incrementAndGet(); banned = true; break; } // IP ban: stop all requests at once
            if (r.statusCode() == 429) { R429.incrementAndGet(); long ra = 60; try { ra = Long.parseLong(r.headers().firstValue("Retry-After").orElse("60").trim()); } catch (NumberFormatException ignored) { }
                Thread.sleep(Math.min(Math.max(ra, 1), 120) * 1000L); continue; }
            if (r.statusCode() >= 500) { Thread.sleep(3000L * (a + 1)); continue; }
            break;
        }
        FAILED.incrementAndGet();
        throw new RuntimeException(banned ? "HTTP 418 (stopped)" : last);
    }

    static final class Bars { // hourly high, close and quote volume; index n-1 = decision bar T
        final long t0; final int n; final double[] h, c, q;
        Bars(long T, int n) { this.n = n; t0 = T - (n - 1) * H; h = nan(n); c = nan(n); q = nan(n); }
        void put(Object json) {
            long cutoff = t0 + (long) n * H; // = T + 1h, the decision time: a candle must have closed before it
            for (Object r0 : L(json)) { List<Object> r = L(r0); long open = (long) d(r.get(0)), close = (long) d(r.get(6));
                if (close >= cutoff) { REFUSED.incrementAndGet(); continue; }
                int i = (int) Math.floorDiv(open - t0, H);
                if (i < 0 || i >= n || !Double.isNaN(c[i])) continue; h[i] = d(r.get(2)); c[i] = d(r.get(4)); q[i] = d(r.get(7)); }
        }
        boolean ok(int i) { return i >= 0 && i < n && !Double.isNaN(c[i]); }
        Bars cut() { Bars x = new Bars(t0 + (long) (n - 2) * H, n - 1); // the same history ending one hour earlier
            System.arraycopy(h, 0, x.h, 0, n - 1); System.arraycopy(c, 0, x.c, 0, n - 1); System.arraycopy(q, 0, x.q, 0, n - 1); return x; }
    }
    static double[] nan(int n) { double[] a = new double[n]; Arrays.fill(a, Double.NaN); return a; }
    static Bars fetch(String sym, long T, int n) throws Exception {
        Bars b = new Bars(T, n);
        b.put(J.parse(get(API + "klines?symbol=" + sym + "&interval=1h&limit=1000&endTime=" + (T + H - 1))));
        if (n > 1000) b.put(J.parse(get(API + "klines?symbol=" + sym + "&interval=1h&limit=" + (n - 1000) + "&endTime=" + (T - 1000 * H + H - 1))));
        return b;
    }

    /** Same definitions as LiveScanner.features. elig=false: not eligible at T; else sig = the breakout signals of rules A, B, C. */
    static final class F { boolean elig; boolean[] sig = new boolean[3]; double[] rmax = {Double.NaN, Double.NaN, Double.NaN};
        double close = Double.NaN, z = Double.NaN, strength = 0, adv = Double.NaN, sigma = Double.NaN; }
    static F features(Bars b, long T) {
        F f = new F();
        int t = b.n - 1, iD = (int) ((Math.floorDiv(T, 86_400_000L) * 86_400_000L - b.t0) / H);
        double[] dq = new double[32], dc = new double[32]; int[] dn = new int[32];
        for (int k = 1; k <= 31; k++) { int s0 = iD - 24 * k; double cl = Double.NaN, vq = 0; int nb = 0;
            for (int i = s0; i < s0 + 24; i++) if (b.ok(i)) { cl = b.c[i]; vq += b.q[i]; nb++; }
            dn[k] = nb; dq[k] = vq; dc[k] = cl; }
        int seg = -1, prev = -1; double prevC = Double.NaN;
        for (int i = 0; i <= iD - 1; i++) { if (!b.ok(i)) continue;
            if (prev < 0 || i - prev - 1 > 168 || Math.abs(Math.log(b.c[i] / prevC)) > Math.log(10)) seg = i;
            prev = i; prevC = b.c[i]; }
        boolean ageOk = seg >= 0 && (seg == 0 || iD - seg >= 720);
        int bars = 0; double[] w = new double[30];
        for (int k = 1; k <= 30; k++) { bars += dn[k]; w[k - 1] = dq[k]; }
        Arrays.sort(w); double adv = (w[14] + w[15]) / 2;
        double m = 0, m2 = 0; int nr = 0;
        for (int k = 1; k <= 30; k++) if (dn[k] > 0 && dn[k + 1] > 0) { double r = Math.log(dc[k] / dc[k + 1]); m += r; m2 += r * r; nr++; }
        double sigma = nr > 10 ? Math.sqrt(Math.max(0, (m2 - m * m / nr) / (nr - 1))) : Double.NaN;
        f.adv = adv; f.sigma = sigma;
        double[] cw = new double[30]; int nc = 0; for (int k = 1; k <= 30; k++) if (dn[k] > 0) cw[nc++] = dc[k];
        boolean stable = false;
        if (nc > 10) { double[] cs = Arrays.copyOf(cw, nc); Arrays.sort(cs); double mc = cs[nc / 2]; stable = mc > 0.95 && mc < 1.05 && !Double.isNaN(sigma) && sigma < 0.005; }
        if (!(dn[1] > 0 && ageOk && bars >= 0.90 * 720 && adv >= MIN_ADV && !stable && !Double.isNaN(sigma))) return f;
        for (int i = t - 47; i <= t; i++) if (!b.ok(i)) return f;
        f.elig = true; f.close = b.c[t]; f.strength = b.ok(t - 24) ? b.c[t] / b.c[t - 24] - 1 : 0;
        double[] v24 = new double[31];
        for (int k = 0; k <= 30; k++) { double s = 0; for (int i = t - 24 * k - 23; i <= t - 24 * k; i++) s += (i >= 0 && !Double.isNaN(b.q[i])) ? b.q[i] : 0; v24[k] = s; }
        double sv = 0, sv2 = 0; for (int k = 1; k <= 30; k++) { sv += v24[k]; sv2 += v24[k] * v24[k]; }
        double var = (sv2 - sv * sv / 30) / 29, z = var > 0 ? (v24[0] - sv / 30) / Math.sqrt(var) : Double.NaN;
        f.z = z;
        for (int v = 0; v < 3; v++) { int win = N[v] * 24; double mx = Double.NEGATIVE_INFINITY; int valid = 0;
            for (int i = t - win; i < t; i++) if (b.ok(i)) { valid++; mx = Math.max(mx, b.h[i]); }
            boolean full = t - win >= 0 && valid >= 0.9 * win;
            f.rmax[v] = full ? mx : Double.NaN;
            f.sig[v] = full && b.c[t] > mx && !Double.isNaN(z) && z >= Z[v]; }
        return f;
    }
    /** v0.1 interface: null = not eligible at T, else the breakout signals of rules A, B, C. */
    static boolean[] signals(Bars b, long T) { F f = features(b, T); return f.elig ? f.sig : null; }

    static double halfSpread(double adv) { // Phase 2 Amendment 1 live-book model (90th percentile), as LiveScanner
        return adv > 0 ? Math.min(0.0025, Math.max(0.00005, 0.5 * Math.exp(2.061038253555153 - 0.6170644871787099 * Math.log(adv) + 1.28 * 0.9924164554339368))) : 0.0025;
    }
    static double slip(F f) { return halfSpread(f.adv) + ((f.adv > 0 && !Double.isNaN(f.sigma)) ? f.sigma * Math.sqrt(COST_NOTIONAL / f.adv) : 0.01); }

    static String iso(long ms) { return Instant.ofEpochMilli(ms).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString().replace(":00:00Z", ":00Z"); }
    static String ist(long ms) { return java.time.format.DateTimeFormatter.ofPattern("HH:mm").format(Instant.ofEpochMilli(ms).atZone(ZoneId.of("Asia/Kolkata"))) + " IST"; }
    static String px(String v) { return new java.math.BigDecimal(v).round(new java.math.MathContext(5)).stripTrailingZeros().toPlainString(); }
    static String f6(double x) { return Double.isNaN(x) ? "" : x == Math.rint(x) && Math.abs(x) < 1e15 ? String.valueOf((long) x) : String.format(Locale.ROOT, "%.8g", x); }
    static String clean(String s) { return s.replace(',', ';').replace('\n', ' '); }

    static void fill(java.nio.file.Path out) throws Exception { // full-hour push = template + LiveScanner decision, signals and warnings
        String t = java.nio.file.Files.readString(java.nio.file.Path.of("push-template.txt")).trim(), s = java.nio.file.Files.readString(out.resolve("summary.txt"));
        java.util.function.Function<String, String> g = re -> { var m = java.util.regex.Pattern.compile(re).matcher(s); return m.find() ? m.group(1) : ""; };
        String dec = g.apply("eligible \\d+; ([A-Z ]+?);"), a1 = g.apply("; A1 (ON|OFF)"), open = g.apply("; open (\\d+);");
        List<String> sig = new ArrayList<>(), warn = new ArrayList<>();
        for (String n : java.nio.file.Files.readAllLines(out.resolve("notify.txt"))) { String[] w = n.trim().split(" +"); String so = n.contains("[signal only]") ? " (signal only)" : "";
            if (n.startsWith("PAPER BUY ")) sig.add("BUY " + w[2] + " " + w[3].replace("USDT", "") + " " + px(w[5]) + so);
            else if (n.startsWith("PAPER SELL ")) sig.add("SELL " + w[2] + " " + w[3].replace("USDT", "") + " " + w[4].toLowerCase(Locale.ROOT) + " " + w[6] + so);
            else if (n.startsWith("PORTFOLIO WARNING ")) warn.add("PORTFOLIO WARNING " + w[2] + " " + w[4] + (n.contains("PAUSED") ? " NEW BUYS PAUSED" : ""));
            else if (n.startsWith("MANIPULATION WARNING (held) ")) warn.add("MANIPULATION WARNING held " + w[3] + " " + w[4].replace(":", "").replace("USDT", ""));
            else if (n.startsWith("MANIPULATION WARNING ")) warn.add("MANIPULATION WARNING " + w[2] + " " + w[3].replace(":", "").replace("USDT", ""));
            else if (n.startsWith("DATA UNAVAILABLE")) warn.add("DATA PROBLEM"); }
        String d = switch (dec) {
            case "SIGNALS" -> "PAPER TRADE (unvalidated)";
            case "HOLD" -> "HOLD: " + open + " open paper positions" + ("OFF".equals(a1) ? "; buys off in BTC downtrend" : "");
            case "NO TRADE" -> "ON".equals(a1) ? "NO TRADE: no coin broke out on high volume" : "NO TRADE: buys off in BTC downtrend";
            case "DATA UNAVAILABLE" -> "DATA UNAVAILABLE: no new entries this hour";
            default -> "SYSTEM ERROR: scanner summary unreadable"; };
        System.out.println(t.replace("{DECISION}", d).replace("{SIGNALS}", sig.isEmpty() ? "none" : String.join("; ", sig))
                .replace("{WARN}", warn.isEmpty() ? "" : "; " + String.join("; ", warn)));
    }

    public static void main(String[] a) throws Exception {
        if (a.length == 2 && a[0].equals("fill")) { fill(java.nio.file.Path.of(a[1])); return; }
        long javaStart = System.currentTimeMillis();
        String ws = System.getenv("HC_WEIGHT_SOFT"); if (ws != null && !ws.isBlank()) WEIGHT_SOFT = Integer.parseInt(ws.trim());
        String rs = System.getenv("RUN_START");
        long start = rs != null && !rs.isBlank() ? Instant.parse(rs.trim()).toEpochMilli() : System.currentTimeMillis();
        long server = (long) d(M(J.parse(get(API + "time"))).get("serverTime"));
        boolean asOf = a.length > 0;
        long T = asOf ? Instant.parse(a[0].replace("Z", ":00Z")).toEpochMilli() : Math.floorDiv(server, H) * H - H, TC = T + H;
        Map<String, String> base = new TreeMap<>(); // TRADING USDT spot pairs minus the pre-registered exclusions (as LiveScanner)
        for (Object s0 : L(M(J.parse(get(API + "exchangeInfo?permissions=SPOT"))).get("symbols"))) { Map<String, Object> s = M(s0);
            if (!"USDT".equals(s.get("quoteAsset")) || !"TRADING".equals(s.get("status"))) continue;
            String ba = (String) s.get("baseAsset"); boolean tok = false;
            for (Object ps : L(s.getOrDefault("permissionSets", List.of()))) for (Object g : L(ps)) if ("TRD_GRP_261".equals(g)) tok = true;
            if (!tok && !EXCL.contains(ba)) base.put((String) s.get("symbol"), ba); }
        Bars btc = fetch("BTCUSDT", T, 1400); // A1: BTC close > 1,200-hour average (forward-filled)
        double[] ff = new double[btc.n]; double lastC = Double.NaN, sum = 0; int cnt = 0, btcMissing = 0;
        for (int i = 0; i < btc.n; i++) { if (btc.ok(i)) lastC = btc.c[i]; ff[i] = lastC; }
        for (int i = btc.n - 1200; i < btc.n; i++) { if (!Double.isNaN(ff[i])) { sum += ff[i]; cnt++; } if (!btc.ok(i)) btcMissing++; }
        double sma = sum / 1200, px = ff[btc.n - 1], chg24 = px / ff[btc.n - 25] - 1; boolean on = cnt == 1200 && px > sma;
        ExecutorService ex = Executors.newFixedThreadPool(8); Map<String, Bars> bars = new ConcurrentHashMap<>(); List<Future<?>> fs = new ArrayList<>();
        for (String s : base.keySet()) fs.add(ex.submit(() -> { try { bars.put(s, fetch(s, T, 1000)); } catch (Exception e) { ERR.add(s + " " + e.getMessage()); } return null; }));
        for (Future<?> f : fs) f.get(); ex.shutdown();
        int elig = 0; int[] ns = new int[3]; TreeSet<String> opp = new TreeSet<>();
        int noLatest = 0, gap48Coins = 0, gap48 = 0;
        List<Object[]> newBreakouts = new ArrayList<>(); // {symbol, rule index, features}
        for (String sym : new TreeSet<>(bars.keySet())) { Bars b = bars.get(sym);
            if (!b.ok(b.n - 1)) noLatest++;
            int g = 0; for (int i = b.n - 48; i < b.n; i++) if (!b.ok(i)) g++; if (g > 0) { gap48Coins++; gap48 += g; }
            F f = features(b, T); if (!f.elig) continue; elig++;
            double mx = Double.NEGATIVE_INFINITY; for (int i = 0; i < b.n - 1; i++) if (b.ok(i)) mx = Math.max(mx, b.h[i]);
            if (b.c[b.n - 1] > mx) try { Bars b2 = fetch(sym, T, 1400); F f2 = features(b2, T); if (f2.elig) f = f2; else f.sig = new boolean[3]; bars.put(sym, b2); b = b2; }
                catch (Exception e) { ERR.add(sym + " 55d " + e.getMessage()); }
            for (int v = 0; v < 3; v++) if (f.sig[v]) { ns[v]++; opp.add(sym);
                F pf = features(b.cut(), T - H); // LiveScanner records a breakout only in its first hour
                if (!(pf.elig && pf.sig[v])) newBreakouts.add(new Object[]{sym, v, f}); } }
        boolean fresh = btc.ok(btc.n - 1) && (asOf || server - TC < 90 * 60_000L) && bars.size() >= 0.9 * base.size();
        // breakouts that cannot be bought this hour are recorded as WATCHLIST rows (same format as LiveScanner, plus liquidity and cost)
        List<String> watch = new ArrayList<>();
        String now = iso(asOf ? TC + 5 * 60_000L : System.currentTimeMillis()), tag = iso(T).substring(0, 13).replace("-", "").replace("T", "");
        if (!on || !fresh) for (Object[] o : newBreakouts) {
            String sym = (String) o[0]; int v = (Integer) o[1]; F f = (F) o[2]; String pair = sym.replace("USDT", "/USDT");
            String ev = String.format(Locale.ROOT, "1h close %s above %d-day high %s; 24h volume z %.2f (min %.0f); 24h return %+.1f%%; BTC %s 1200h avg (%.0f vs %.0f)",
                    f6(f.close), N[v], f6(f.rmax[v]), f.z, Z[v], f.strength * 100, on ? "above" : "below", px, sma);
            String spread = "replay: no book";
            if (!asOf) try { Map<String, Object> bk = M(J.parse(get(API + "ticker/bookTicker?symbol=" + sym))); double bid = d(bk.get("bidPrice")), ask = d(bk.get("askPrice"));
                spread = String.format(Locale.ROOT, "book spread now %.1f bp", (ask - bid) / ((bid + ask) / 2) * 1e4); } catch (Exception e) { spread = "book unavailable"; }
            String liq = String.format(Locale.ROOT, "; liquidity: median daily volume $%.1fM; max paper size $%.0f (1%% of median hourly volume); %s; modelled cost %.2f%% per side plus 0.10%% fee",
                    f.adv / 1e6, 0.01 * f.adv / 24, spread, slip(f) * 100);
            watch.add(String.join(",", "WL-" + tag + "-" + RULE[v] + "-" + sym, now, "v0.1-EXP/" + RULE[v], sym, "Binance", pair,
                    clean((fresh ? "breakout seen but BTC trend filter off; " : "breakout seen but data incomplete; ") + ev + liq),
                    API + "klines?interval=1h&symbol=" + sym, "entries need BTC above its 1200h average", iso(TC + 24 * H), "OPEN")); }
        java.nio.file.Files.writeString(java.nio.file.Path.of("watchlist.add.csv"), watch.isEmpty() ? "" : String.join("\n", watch) + "\n");
        double dist = (px / sma - 1) * 100;
        String errs = String.join(" | ", ERR.subList(0, Math.min(4, ERR.size()))).replace(',', ';');
        String dec = !fresh ? "DATA UNAVAILABLE; newest data missing or older than 90 min or under 90% of pairs fetched"
                : on ? "FULL SCAN NEEDED; A1 ON (this row is not logged)"
                : String.format(Locale.ROOT, "NO TRADE; A1 OFF (BTC %.0f vs 1200h avg %.0f); survey: %d scanned; %d eligible; %d breakouts (A%d B%d C%d) blocked by the BTC filter; no open positions",
                        px, sma, bars.size(), elig, opp.size(), ns[0], ns[1], ns[2]);
        System.out.println(String.format(Locale.ROOT, "A1=%s btc=%.2f sma1200=%.2f bar=%s data=%s scanned=%d eligible=%d opportunities=%d A=%d B=%d C=%d",
                on ? "ON" : "OFF", px, sma, iso(T), fresh ? "FRESH" : "STALE", bars.size(), elig, opp.size(), ns[0], ns[1], ns[2]));
        System.out.println(String.join(",", "SCAN-" + tag, iso(start), iso(System.currentTimeMillis()), iso(Math.floorDiv(start, H) * H + 5 * 60_000L), "v0.1-EXP",
                "binance data-api 1h klines (survey of all USDT pairs)", iso(TC), String.valueOf(bars.size()), String.valueOf(elig), String.valueOf(opp.size()), dec, errs));
        long next = Math.floorDiv(System.currentTimeMillis(), H) * H + H + 5 * 60_000L;
        String health = ERR.isEmpty() ? "OK" : "OK (" + ERR.size() + " coins not fetched)", head = "OpenCrypto " + ist(start), tail = " | Next " + ist(next).replace(" IST", "") + " | paper";
        String mkt = String.format(Locale.ROOT, " | BTC $%,.0f, %.0f%% %s 50-day avg", px, Math.abs(dist), dist < 0 ? "below" : "above");
        String svy = String.format(Locale.ROOT, " | Scanned %d coins, %d tradeable | Opportunities %d", bars.size(), elig, opp.size());
        System.out.println(!fresh ? head + " | DATA UNAVAILABLE: " + bars.size() + " of " + base.size() + " coins, data " + (server - TC) / 60000 + " min old | Signals none" + mkt + " | Health DATA PROBLEM" + tail
                : head + (on ? " | FULL SCAN NEEDED: buys on in BTC uptrend | Signals see full scan" : " | NO TRADE: buys off in BTC downtrend | Signals none") + mkt + svy + " | Health " + health + tail);
        String tpl = head + " | {DECISION} | Signals {SIGNALS}" + mkt + svy + " | Health " + health + "{WARN}" + tail;
        System.out.println(tpl); java.nio.file.Files.writeString(java.nio.file.Path.of("push-template.txt"), tpl + "\n");
        long javaEnd = System.currentTimeMillis();
        String metrics = String.join(",", "SCAN-" + tag, iso(start), iso(javaStart), iso(javaEnd), String.format(Locale.ROOT, "%.1f", (javaEnd - javaStart) / 1000.0),
                iso(server), iso(TC), asOf ? "replay" : String.valueOf((server - TC) / 1000), String.valueOf(REQ.get()), String.valueOf(BADRESP.get()), String.valueOf(FAILED.get()),
                String.valueOf(R429.get()), String.valueOf(R418.get()), String.valueOf(MAXW.get()), String.valueOf(base.size()), String.valueOf(bars.size()), String.valueOf(noLatest),
                String.valueOf(gap48Coins), String.valueOf(gap48), String.valueOf(btcMissing), String.valueOf(REFUSED.get()), String.valueOf(watch.size()), VERSION.replace(' ', '-'), "PUSHED", "RECORDED");
        System.out.println(metrics); java.nio.file.Files.writeString(java.nio.file.Path.of("run-metrics.add.csv"), metrics + "\n");
        if (!fresh) System.exit(2);
    }
}
