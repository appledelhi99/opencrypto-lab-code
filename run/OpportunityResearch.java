import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.regex.*;

/**
 * OpenCrypto Lab - OpportunityResearch v0.1. RESEARCH ONLY: it never trades, never creates paper positions and changes no rule of the
 * UNVALIDATED EXPERIMENTAL strategies A, B, C (v0.1-EXP). Free Binance public market data only (data-api.binance.vision), closed candles only.
 *   track  <watchlist.csv> <asOfBarOpen> <outDir>
 *          follows every WATCHLIST breakout: returns 1h/4h/24h/3d/7d/14d after the signal, MFE/MAE, liquidity, modelled costs, rulebook exit
 *   rescan <fromBarOpen> <toBarOpen> <outDir> [watchlist.csv] [scans.csv]
 *          re-detects every breakout hour by hour with the production definitions and checks the journal (missing watchlist rows,
 *          hourly counts that differ from the scan rows)
 *   bands  <fromBarOpen> <toBarOpen> <asOfBarOpen> <outDir> [current|all] [allow-test-period]
 *          volume bands $0.5-1M, $1-5M and >=$5M (30-day median daily quote volume): breakout episodes with every other eligibility
 *          rule unchanged, the same forward measures. Refuses windows inside the consumed test period (2024-07-01..2026-11-30) unless told.
 * Bar arguments are UTC candle open times, e.g. 2026-12-21T02:00Z. Each mode writes CSV/TSV files and summary.txt in outDir.
 * Request weight: pauses at 3,000 of Binance's 6,000 per minute (env OR_WEIGHT_SOFT), leaving room for the hourly run.
 */
public class OpportunityResearch {
    static final String VERSION = "OpportunityResearch v0.1", API = "https://data-api.binance.vision/api/v3/";
    static final long H = 3_600_000L, DAY = 86_400_000L;
    static final double FEE = 0.001, COST_NOTIONAL = 2000, MIN_ADV = 5e6;
    static final int[] N = {55, 55, 10}, TIMEH = {336, 168, 336}, HOR = {1, 4, 24, 72, 168, 336};
    static final double[] Z = {2, 3, 3};
    static final String[] RULE = {"A", "B", "C"}, HN = {"1h", "4h", "24h", "3d", "7d", "14d"}, BAND = {"0.5-1M", "1-5M", ">=5M"};
    static final double[] BAND_LO = {5e5, 1e6, 5e6};
    static final long VAL0 = Instant.parse("2023-01-01T00:00:00Z").toEpochMilli(), TEST0 = Instant.parse("2024-07-01T00:00:00Z").toEpochMilli(),
            TEST1 = Instant.parse("2026-12-01T00:00:00Z").toEpochMilli();
    static final Set<String> EXCL = Set.of("BULL", "BEAR", "ETHBULL", "ETHBEAR", "EOSBULL", "EOSBEAR", "XRPBULL", "XRPBEAR", "BNBBULL", "BNBBEAR",
            "AEUR", "AUD", "BFUSD", "BKRW", "BUSD", "DAI", "EUR", "EURI", "FDUSD", "GBP", "PAX", "RLUSD", "RWUSD", "SUSD", "TUSD", "USD1", "USDC", "USDE",
            "USDP", "USDS", "USDSB", "USDSOLD", "UST", "USTC", "XUSD", "PAXG", "XAUT", "WBTC", "WBETH", "BETH", "BNSOL");

    // ------------------------------------------------------------------ HTTP: rate-limited, counted (same policy as HourlyCheck v0.2)
    static final HttpClient HC = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build();
    static final AtomicInteger REQ = new AtomicInteger(), BADRESP = new AtomicInteger(), FAILED = new AtomicInteger(), R429 = new AtomicInteger(),
            R418 = new AtomicInteger(), MAXW = new AtomicInteger(), REFUSED = new AtomicInteger(), PAUSES = new AtomicInteger();
    static volatile int lastW = 0; static volatile boolean banned = false;
    static final int WEIGHT_SOFT = envInt("OR_WEIGHT_SOFT", 3000); // research runs keep to half of Binance's 6,000 weight per minute, leaving room for the hourly run
    static int envInt(String k, int dflt) { try { String v = System.getenv(k); return v == null || v.isBlank() ? dflt : Integer.parseInt(v.trim()); } catch (NumberFormatException e) { return dflt; } }
    static synchronized void throttle() throws InterruptedException {
        if (lastW >= WEIGHT_SOFT) { PAUSES.incrementAndGet(); long now = System.currentTimeMillis(); Thread.sleep(60_000L - now % 60_000L + 1_000L); lastW = 0; }
    }
    static String get(String url) throws Exception {
        String last = "";
        for (int a = 0; a < 5; a++) {
            if (banned) break;
            throttle();
            HttpResponse<String> r; REQ.incrementAndGet();
            try { r = HC.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                    .header("User-Agent", "OpenCryptoResearchLab/0.2 (paper research)").GET().build(), HttpResponse.BodyHandlers.ofString());
            } catch (Exception e) { BADRESP.incrementAndGet(); last = e.getClass().getSimpleName(); Thread.sleep(1500L * (a + 1)); continue; }
            r.headers().firstValue("x-mbx-used-weight-1m").ifPresent(v -> { try { int w = Integer.parseInt(v.trim()); lastW = w; MAXW.accumulateAndGet(w, Math::max); } catch (NumberFormatException ignored) { } });
            if (r.statusCode() == 200) return r.body();
            BADRESP.incrementAndGet(); last = "HTTP " + r.statusCode();
            if (r.statusCode() == 418) { R418.incrementAndGet(); banned = true; break; }
            if (r.statusCode() == 429) { R429.incrementAndGet(); long ra = 60; try { ra = Long.parseLong(r.headers().firstValue("Retry-After").orElse("60").trim()); } catch (NumberFormatException ignored) { }
                Thread.sleep(Math.min(Math.max(ra, 1), 120) * 1000L); continue; }
            if (r.statusCode() >= 500) { Thread.sleep(3000L * (a + 1)); continue; }
            break;
        }
        FAILED.incrementAndGet();
        throw new RuntimeException(banned ? "HTTP 418 (stopped)" : last);
    }
    static String httpLine() {
        return String.format(Locale.ROOT, "api requests %d; failed attempts %d; failed calls %d; HTTP 429 %d; HTTP 418 %d; max used weight per minute %d of 6000 (own pause at %d); throttle pauses %d; candles refused (not closed) %d",
                REQ.get(), BADRESP.get(), FAILED.get(), R429.get(), R418.get(), MAXW.get(), WEIGHT_SOFT, PAUSES.get(), REFUSED.get());
    }

    // ------------------------------------------------------------------ minimal JSON (same as LiveScanner)
    static final class J {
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

    // ------------------------------------------------------------------ hourly series [from, to] by candle open time; closed candles only
    static final class S {
        final long t0; final int n; final double[] o, h, l, c, q;
        S(long from, long to) { t0 = from; n = (int) ((to - from) / H) + 1; o = nan(n); h = nan(n); l = nan(n); c = nan(n); q = nan(n); }
        boolean ok(int i) { return i >= 0 && i < n && !Double.isNaN(c[i]); }
        int idx(long t) { return (int) Math.floorDiv(t - t0, H); }
        long time(int i) { return t0 + (long) i * H; }
    }
    static double[] nan(int n) { double[] a = new double[n]; Arrays.fill(a, Double.NaN); return a; }
    static S fetchRange(String sym, long from, long to) throws Exception {
        S s = new S(from, to); long start = from, cutoff = to + H; // a candle must have closed before the hour after `to`
        while (start <= to) {
            List<Object> r = L(J.parse(get(API + "klines?symbol=" + sym + "&interval=1h&limit=1000&startTime=" + start + "&endTime=" + (to + H - 1))));
            if (r.isEmpty()) break;
            long maxOpen = start;
            for (Object r0 : r) { List<Object> k = L(r0); long open = (long) d(k.get(0)), close = (long) d(k.get(6)); maxOpen = Math.max(maxOpen, open);
                if (close >= cutoff) { REFUSED.incrementAndGet(); continue; }
                int i = s.idx(open); if (i < 0 || i >= s.n || !Double.isNaN(s.c[i])) continue;
                s.o[i] = d(k.get(1)); s.h[i] = d(k.get(2)); s.l[i] = d(k.get(3)); s.c[i] = d(k.get(4)); s.q[i] = d(k.get(7)); }
            if (r.size() < 1000) break;
            start = maxOpen + H;
        }
        return s;
    }
    /** A1 at every index: BTC forward-filled close above its 1,200-hour simple average (production definition). */
    static boolean[] regime(S b) {
        boolean[] up = new boolean[b.n]; double[] ff = new double[b.n]; double last = Double.NaN;
        for (int i = 0; i < b.n; i++) { if (b.ok(i)) last = b.c[i]; ff[i] = last; }
        double sum = 0; int cnt = 0;
        for (int i = 0; i < b.n; i++) { if (!Double.isNaN(ff[i])) { sum += ff[i]; cnt++; } if (i >= 1200 && !Double.isNaN(ff[i - 1200])) { sum -= ff[i - 1200]; cnt--; }
            up[i] = cnt == 1200 && ff[i] > sum / 1200; }
        return up;
    }

    // ------------------------------------------------------------------ eligibility and breakout: LiveScanner/HourlyCheck definitions on a 1,400-hour window
    static final class F { boolean base, elig; String why = ""; double adv = Double.NaN, sigma = Double.NaN, close = Double.NaN, z = Double.NaN;
        double[] rmax = {Double.NaN, Double.NaN, Double.NaN}; boolean[] brk = new boolean[3], sig = new boolean[3]; }
    /** base = every eligibility check except the volume minimum; elig = base and volume >= minAdv (minAdv 5e6 = production). */
    static F feat(S s, int e, double minAdv) {
        final int n = 1400; F f = new F(); int ws = e - n + 1, t = n - 1; long T = s.time(e), t0 = T - (long) (n - 1) * H;
        java.util.function.IntPredicate ok = i -> i >= 0 && i < n && s.ok(ws + i);
        int iD = (int) ((Math.floorDiv(T, DAY) * DAY - t0) / H);
        double[] dq = new double[32], dc = new double[32]; int[] dn = new int[32];
        for (int k = 1; k <= 31; k++) { int s0 = iD - 24 * k; double cl = Double.NaN, vq = 0; int nb = 0;
            for (int i = s0; i < s0 + 24; i++) if (ok.test(i)) { cl = s.c[ws + i]; vq += s.q[ws + i]; nb++; }
            dn[k] = nb; dq[k] = vq; dc[k] = cl; }
        int seg = -1, prev = -1; double prevC = Double.NaN;
        for (int i = 0; i <= iD - 1; i++) { if (!ok.test(i)) continue;
            if (prev < 0 || i - prev - 1 > 168 || Math.abs(Math.log(s.c[ws + i] / prevC)) > Math.log(10)) seg = i;
            prev = i; prevC = s.c[ws + i]; }
        boolean ageOk = seg >= 0 && (seg == 0 || iD - seg >= 720);
        int bars = 0; double[] w = new double[30];
        for (int k = 1; k <= 30; k++) { bars += dn[k]; w[k - 1] = dq[k]; }
        Arrays.sort(w); f.adv = (w[14] + w[15]) / 2;
        double m = 0, m2 = 0; int nr = 0;
        for (int k = 1; k <= 30; k++) if (dn[k] > 0 && dn[k + 1] > 0) { double r = Math.log(dc[k] / dc[k + 1]); m += r; m2 += r * r; nr++; }
        f.sigma = nr > 10 ? Math.sqrt(Math.max(0, (m2 - m * m / nr) / (nr - 1))) : Double.NaN;
        double[] cw = new double[30]; int nc = 0; for (int k = 1; k <= 30; k++) if (dn[k] > 0) cw[nc++] = dc[k];
        boolean stable = false;
        if (nc > 10) { double[] cs = Arrays.copyOf(cw, nc); Arrays.sort(cs); double mc = cs[nc / 2]; stable = mc > 0.95 && mc < 1.05 && !Double.isNaN(f.sigma) && f.sigma < 0.005; }
        boolean nonVol = dn[1] > 0 && ageOk && bars >= 0.90 * 720 && !stable && !Double.isNaN(f.sigma);
        boolean volOk = f.adv >= minAdv;
        if (!(nonVol && volOk)) f.why = dn[1] == 0 ? "no_trading_yesterday" : !ageOk ? "listed_under_30d" : bars < 648 ? "data_gaps" : !volOk ? "median_volume_under_minimum" : stable ? "stable_like" : "no_volatility";
        boolean full48 = true; for (int i = t - 47; i <= t; i++) if (!ok.test(i)) { full48 = false; break; }
        if (f.why.isEmpty() && !full48) f.why = "missing_bar_48h";
        f.base = nonVol && full48; f.elig = f.base && volOk;
        if (ok.test(t)) f.close = s.c[ws + t];
        double[] v24 = new double[31];
        for (int k = 0; k <= 30; k++) { double sm = 0; for (int i = t - 24 * k - 23; i <= t - 24 * k; i++) sm += (i >= 0 && ok.test(i)) ? s.q[ws + i] : 0; v24[k] = sm; }
        double sv = 0, sv2 = 0; for (int k = 1; k <= 30; k++) { sv += v24[k]; sv2 += v24[k] * v24[k]; }
        double var = (sv2 - sv * sv / 30) / 29; f.z = var > 0 ? (v24[0] - sv / 30) / Math.sqrt(var) : Double.NaN;
        for (int v = 0; v < 3; v++) { int win = N[v] * 24; double mx = Double.NEGATIVE_INFINITY; int valid = 0;
            for (int i = t - win; i < t; i++) if (ok.test(i)) { valid++; mx = Math.max(mx, s.h[ws + i]); }
            f.rmax[v] = (t - win >= 0 && valid >= 0.9 * win) ? mx : Double.NaN;
            f.brk[v] = !Double.isNaN(f.rmax[v]) && !Double.isNaN(f.close) && f.close > f.rmax[v] && !Double.isNaN(f.z) && f.z >= Z[v];
            f.sig[v] = f.elig && f.brk[v]; }
        return f;
    }
    static double halfSpread(double adv) { return adv > 0 ? Math.min(0.0025, Math.max(0.00005, 0.5 * Math.exp(2.061038253555153 - 0.6170644871787099 * Math.log(adv) + 1.28 * 0.9924164554339368))) : 0.0025; }
    static double impact(F f) { return (f.adv > 0 && !Double.isNaN(f.sigma)) ? f.sigma * Math.sqrt(COST_NOTIONAL / f.adv) : 0.01; }
    static double slip(F f) { return halfSpread(f.adv) + impact(f); }
    /** max of the highs of the previous 240 hours at every index (monotonic deque); a close above it is necessary for any breakout */
    static double[] max240(S s) {
        double[] out = nan(s.n); ArrayDeque<Integer> dq = new ArrayDeque<>();
        for (int t = 0; t < s.n; t++) {
            if (t >= 1 && s.ok(t - 1)) { while (!dq.isEmpty() && s.h[dq.peekLast()] <= s.h[t - 1]) dq.pollLast(); dq.addLast(t - 1); }
            while (!dq.isEmpty() && dq.peekFirst() < t - 240) dq.pollFirst();
            out[t] = dq.isEmpty() ? Double.NEGATIVE_INFINITY : s.h[dq.peekFirst()];
        }
        return out;
    }

    // ------------------------------------------------------------------ forward measures after a signal at the close of bar e
    static final class Fw { boolean entered; double obs, fill, sl, jump24 = 0; double[] gross = nan(6), net = nan(6), mfe = nan(6), mae = nan(6);
        String exit = "NO_ENTRY"; long exitTime; double shadowNet = Double.NaN; int held, horizonsDone; }
    static Fw forward(S s, int e, double sl, int rule, int lastIdx) {
        Fw w = new Fw(); w.obs = s.c[e]; w.sl = sl;
        for (int i = Math.max(1, e - 23); i <= e; i++) if (s.ok(i) && s.ok(i - 1)) w.jump24 = Math.max(w.jump24, s.h[i] / s.c[i - 1] - 1);
        int ei = e + 1; if (ei > lastIdx || !s.ok(ei)) return w;
        w.entered = true; w.fill = s.o[ei] * (1 + sl);
        double mx = Double.NEGATIVE_INFINITY, mn = Double.POSITIVE_INFINITY, lastC = Double.NaN; int hi = 0;
        for (int k = ei; k <= Math.min(lastIdx, e + 336); k++) {
            if (s.ok(k)) { mx = Math.max(mx, s.h[k]); mn = Math.min(mn, s.l[k]); lastC = s.c[k]; }
            while (hi < 6 && k == e + HOR[hi]) {
                if (!Double.isNaN(lastC)) { w.gross[hi] = lastC / w.obs - 1; w.net[hi] = lastC * (1 - sl) * (1 - FEE) / (w.fill * (1 + FEE)) - 1;
                    w.mfe[hi] = mx / w.fill - 1; w.mae[hi] = mn / w.fill - 1; }
                hi++; }
        }
        w.horizonsDone = hi;
        double tp = w.fill * 1.30, sp = w.fill * 0.70, exit = Double.NaN; int last = ei, tb = ei + TIMEH[rule], xb = lastIdx; String why = "OPEN";
        for (int k = ei; k <= lastIdx; k++) { // rulebook exits: +30% limit, -30% stop (stop first), time stop at the open
            if (k == tb) { if (s.ok(k)) { exit = s.o[k] * (1 - sl); why = "TIME"; xb = k; break; } tb++; }
            if (!s.ok(k)) continue; last = k;
            if (s.o[k] <= sp) { exit = s.o[k] * (1 - sl); why = "STOP"; xb = k; break; }
            if (s.l[k] <= sp) { exit = sp * (1 - sl); why = "STOP"; xb = k; break; }
            if (s.h[k] >= tp) { exit = tp; why = "TARGET"; xb = k; break; } }
        if (Double.isNaN(exit)) { exit = s.c[last] * (1 - sl); xb = last; }
        w.exit = why; w.exitTime = s.time(xb); w.held = xb - ei + (why.equals("TIME") ? 0 : 1);
        w.shadowNet = exit * (1 - FEE) / (w.fill * (1 + FEE)) - 1;
        return w;
    }

    // ------------------------------------------------------------------ helpers
    static long bar(String a) { return Instant.parse(a.replace("Z", ":00Z")).toEpochMilli(); }
    static String iso(long ms) { return Instant.ofEpochMilli(ms).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString().replace(":00:00Z", ":00Z"); }
    static String p(double x) { return Double.isNaN(x) || Double.isInfinite(x) ? "" : String.format(Locale.ROOT, "%.2f", x); }
    static String g(double x) { return Double.isNaN(x) ? "" : String.format(Locale.ROOT, "%.8g", x); }
    static String period(long t) { return t < VAL0 ? "design" : t < TEST0 ? "validation" : t < TEST1 ? "test" : "forward"; }
    static Map<String, String> universe(boolean all) throws Exception {
        Map<String, String> base = new TreeMap<>();
        for (Object s0 : L(M(J.parse(get(API + "exchangeInfo?permissions=SPOT"))).get("symbols"))) { Map<String, Object> s = M(s0);
            if (!"USDT".equals(s.get("quoteAsset"))) continue;
            if (!all && !"TRADING".equals(s.get("status"))) continue;
            String ba = (String) s.get("baseAsset"); boolean tok = false;
            for (Object ps : L(s.getOrDefault("permissionSets", List.of()))) for (Object gg : L(ps)) if ("TRD_GRP_261".equals(gg)) tok = true;
            if (!tok && !EXCL.contains(ba)) base.put((String) s.get("symbol"), (String) s.get("status")); }
        return base;
    }
    static <T> Map<String, T> parallel(Collection<String> syms, java.util.function.Function<String, T> fn, List<String> err) throws Exception {
        ExecutorService ex = Executors.newFixedThreadPool(8); Map<String, T> out = new ConcurrentHashMap<>(); List<Future<?>> fs = new ArrayList<>();
        for (String s : syms) fs.add(ex.submit(() -> { try { T v = fn.apply(s); if (v != null) out.put(s, v); } catch (Exception e) { err.add(s + " " + e.getMessage()); } return null; }));
        for (Future<?> f : fs) f.get(); ex.shutdown(); return out;
    }
    static S fetchOrNull(String sym, long from, long to) { try { return fetchRange(sym, from, to); } catch (Exception e) { throw new RuntimeException(e.getMessage()); } }
    static List<Map<String, String>> readCsv(Path p) throws Exception { // journal CSVs: plain fields (no quoted commas) except old quoted rows, which are skipped
        List<Map<String, String>> out = new ArrayList<>(); if (p == null || !Files.exists(p)) return out;
        List<String> ls = Files.readAllLines(p); if (ls.isEmpty()) return out; String[] hd = ls.get(0).split(",", -1);
        for (String l : ls.subList(1, ls.size())) { if (l.isBlank()) continue; String[] v = l.split(",", -1); Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < hd.length; i++) m.put(hd[i], i < v.length ? v[i] : ""); out.add(m); }
        return out;
    }
    static String fwCols() {
        StringBuilder b = new StringBuilder();
        for (String x : new String[]{"gross", "net", "mfe", "mae"}) for (String hn : HN) b.append(',').append(x).append('_').append(hn).append("_pct");
        return b.append(",rulebook_exit,rulebook_exit_utc,rulebook_net_pct,rulebook_hours_held,horizons_complete").toString();
    }
    static String fwVals(Fw w) {
        StringBuilder b = new StringBuilder();
        for (double[] a : new double[][]{w.gross, w.net, w.mfe, w.mae}) for (double x : a) b.append(',').append(p(x * 100));
        return b.append(',').append(w.exit).append(',').append(w.entered ? iso(w.exitTime) : "").append(',').append(p(w.shadowNet * 100)).append(',')
                .append(w.entered ? String.valueOf(w.held) : "").append(',').append(w.horizonsDone).toString();
    }
    static String liqCols() { return ",median_daily_volume_usd_m,max_paper_size_usd,half_spread_pct,impact_pct,slippage_per_side_pct,round_trip_cost_pct,max_1h_jump_24h_pct"; }
    static String liqVals(F f, Fw w) {
        return "," + p(f.adv / 1e6) + "," + String.format(Locale.ROOT, "%.0f", 0.01 * f.adv / 24) + "," + p(halfSpread(f.adv) * 100) + "," + p(impact(f) * 100) + ","
                + p(slip(f) * 100) + "," + p(2 * (slip(f) + FEE) * 100) + "," + p(w.jump24 * 100);
    }

    // ------------------------------------------------------------------ statistics for summaries
    static final class Agg { final List<double[]> rows = new ArrayList<>(); final Set<String> coins = new TreeSet<>(); final List<Long> weeks = new ArrayList<>(); }
    // row layout: net[6], mfe14, mae14, shadowNet, target(1/0), stop(1/0), entered(1/0), roundTrip, maxPaper, jump24>15%
    static double[] row(Fw w, F f) {
        double[] r = new double[15]; System.arraycopy(w.net, 0, r, 0, 6); r[6] = w.mfe[5]; r[7] = w.mae[5]; r[8] = w.shadowNet;
        r[9] = w.exit.equals("TARGET") ? 1 : 0; r[10] = w.exit.equals("STOP") ? 1 : 0; r[11] = w.entered ? 1 : 0; r[12] = 2 * (slip(f) + FEE);
        r[13] = 0.01 * f.adv / 24; r[14] = w.jump24 > 0.15 ? 1 : 0; return r;
    }
    static double mean(List<Double> x) { double s = 0; for (double v : x) s += v; return x.isEmpty() ? Double.NaN : s / x.size(); }
    static double median(List<Double> x) { if (x.isEmpty()) return Double.NaN; List<Double> y = new ArrayList<>(x); Collections.sort(y); int n = y.size(); return n % 2 == 1 ? y.get(n / 2) : (y.get(n / 2 - 1) + y.get(n / 2)) / 2; }
    static List<Double> col(Agg a, int k, boolean needShadow) { List<Double> x = new ArrayList<>(); for (double[] r : a.rows) if (!Double.isNaN(r[k]) && (!needShadow || r[11] > 0)) x.add(r[k]); return x; }
    static double[] bootCi(Agg a) { // weekly-block bootstrap of the mean rulebook net (1,000 draws, fixed seed)
        Map<Long, double[]> wk = new HashMap<>();
        for (int i = 0; i < a.rows.size(); i++) { double[] r = a.rows.get(i); if (r[11] == 0 || Double.isNaN(r[8])) continue; double[] b = wk.computeIfAbsent(a.weeks.get(i), k -> new double[2]); b[0] += r[8]; b[1]++; }
        if (wk.size() < 2) return new double[]{Double.NaN, Double.NaN};
        double[][] bl = wk.values().toArray(new double[0][]); SplittableRandom rnd = new SplittableRandom(20261221L); double[] mm = new double[1000];
        for (int b = 0; b < 1000; b++) { double s = 0, nn = 0; for (int k = 0; k < bl.length; k++) { double[] x = bl[rnd.nextInt(bl.length)]; s += x[0]; nn += x[1]; } mm[b] = nn > 0 ? s / nn : 0; }
        Arrays.sort(mm); return new double[]{mm[24], mm[974]};
    }
    static String aggHeader() {
        return "events\tcoins\tmean_net_1h\tmean_net_24h\tmean_net_3d\tmean_net_7d\tmean_net_14d\tmedian_net_14d\tshare_mfe14_ge10\tshare_mfe14_ge30\tshare_mae14_le_minus30"
                + "\trulebook_n\trulebook_win_rate\trulebook_mean_net\trulebook_ci95_lo\trulebook_ci95_hi\ttarget_rate\tstop_rate\tmean_round_trip_cost\tmedian_max_paper_usd\tshare_1h_jump_gt15";
    }
    static String aggRow(Agg a) {
        List<Double> m14 = col(a, 6, false), mae = col(a, 7, false), sh = col(a, 8, true);
        double ge10 = 0, ge30 = 0, le30 = 0; for (double v : m14) { if (v >= 0.10) ge10++; if (v >= 0.30) ge30++; } for (double v : mae) if (v <= -0.30) le30++;
        double win = 0; for (double v : sh) if (v > 0) win++;
        double tgt = 0, stp = 0, ent = 0, jump = 0; for (double[] r : a.rows) { if (r[11] > 0) { ent++; tgt += r[9]; stp += r[10]; } jump += r[14]; }
        double[] ci = bootCi(a);
        return String.join("\t", String.valueOf(a.rows.size()), String.valueOf(a.coins.size()), p(mean(col(a, 0, false)) * 100), p(mean(col(a, 2, false)) * 100),
                p(mean(col(a, 3, false)) * 100), p(mean(col(a, 4, false)) * 100), p(mean(col(a, 5, false)) * 100), p(median(col(a, 5, false)) * 100),
                p(m14.isEmpty() ? Double.NaN : ge10 / m14.size()), p(m14.isEmpty() ? Double.NaN : ge30 / m14.size()), p(mae.isEmpty() ? Double.NaN : le30 / mae.size()),
                String.valueOf(sh.size()), p(sh.isEmpty() ? Double.NaN : win / sh.size()), p(mean(sh) * 100), p(ci[0] * 100), p(ci[1] * 100),
                p(ent > 0 ? tgt / ent : Double.NaN), p(ent > 0 ? stp / ent : Double.NaN), p(mean(col(a, 12, false)) * 100), String.format(Locale.ROOT, "%.0f", median(col(a, 13, false))),
                p(a.rows.isEmpty() ? Double.NaN : jump / a.rows.size()));
    }
    static long week(long t) { return Math.floorDiv(t - 345_600_000L, 7 * DAY); } // weeks start Monday 00:00 UTC

    // ================================================================== TRACK
    static void track(Path wl, long asOf, Path out) throws Exception {
        List<String> sum = new ArrayList<>(); sum.add(VERSION + " track as of bar " + iso(asOf) + " (research only; no paper trades)");
        Pattern idp = Pattern.compile("^WL-(\\d{10})-([ABC])-([A-Z0-9]+)$");
        List<String[]> items = new ArrayList<>(); // {watch_id, tag, rule, symbol, reason}
        for (Map<String, String> r : readCsv(wl)) { Matcher m = idp.matcher(r.getOrDefault("watch_id", "")); if (m.matches()) items.add(new String[]{m.group(0), m.group(1), m.group(2), m.group(3), r.getOrDefault("reason", "")}); }
        Map<String, Long> minT = new TreeMap<>();
        for (String[] it : items) { long t = bar(it[1].substring(0, 4) + "-" + it[1].substring(4, 6) + "-" + it[1].substring(6, 8) + "T" + it[1].substring(8, 10) + ":00Z"); minT.merge(it[3], t, Math::min); }
        List<String> err = Collections.synchronizedList(new ArrayList<>());
        long btcFrom = minT.values().stream().min(Long::compare).orElse(asOf) - 1424 * H;
        S btc = minT.isEmpty() ? null : fetchRange("BTCUSDT", btcFrom, asOf); boolean[] up = btc == null ? null : regime(btc);
        Map<String, S> data = parallel(minT.keySet(), sym -> fetchOrNull(sym, minT.get(sym) - 1424 * H, asOf), err);
        List<String> rows = new ArrayList<>();
        rows.add("watch_id,rule,symbol,signal_bar_utc,signal_close_utc,btc_filter_a1,recheck_matches_rule,observed_close,entry_bar_utc,entry_fill" + liqCols() + fwCols());
        Map<String, Agg> agg = new TreeMap<>(); int consistent = 0;
        for (String[] it : items) { S s = data.get(it[3]); int v = "ABC".indexOf(it[2]);
            long t = bar(it[1].substring(0, 4) + "-" + it[1].substring(4, 6) + "-" + it[1].substring(6, 8) + "T" + it[1].substring(8, 10) + ":00Z");
            if (s == null || !s.ok(s.idx(t))) { rows.add(it[0] + "," + it[2] + "," + it[3] + "," + iso(t) + ",,,,,,NO_DATA"); continue; }
            int e = s.idx(t); F f = feat(s, e, MIN_ADV); Fw w = forward(s, e, slip(f), v, s.n - 1);
            boolean a1 = up[btc.idx(t)]; if (f.sig[v]) consistent++;
            rows.add(String.join(",", it[0], it[2], it[3], iso(t), iso(t + H), a1 ? "ON" : "OFF", f.sig[v] ? "Y" : "N", g(w.obs), w.entered ? iso(t + H) : "", w.entered ? g(w.fill) : "")
                    + liqVals(f, w) + fwVals(w));
            for (String key : new String[]{"rule " + it[2], "all rules"}) { Agg a = agg.computeIfAbsent(key, k -> new Agg()); a.rows.add(row(w, f)); a.coins.add(it[3]); a.weeks.add(week(t)); } }
        Files.createDirectories(out); Files.write(out.resolve("blocked-breakouts-tracking.csv"), rows);
        sum.add("watchlist breakouts tracked " + items.size() + "; still matching the production rule at their signal hour " + consistent + "; data errors " + (err.isEmpty() ? "none" : err));
        sum.add("group\t" + aggHeader()); for (var en : agg.entrySet()) sum.add(en.getKey() + "\t" + aggRow(en.getValue()));
        sum.add("Returns are % after 0.10% fees per side and modelled slippage, from a simulated entry at the next hourly open; MFE/MAE from that entry; rulebook = +30% target, -30% stop, A/C 14-day and B 7-day time stop.");
        sum.add(httpLine()); Files.write(out.resolve("summary.txt"), sum); sum.forEach(System.out::println);
    }

    // ================================================================== RESCAN
    static void rescan(long from, long to, Path out, Path wl, Path scans) throws Exception {
        List<String> sum = new ArrayList<>(); sum.add(VERSION + " rescan " + iso(from) + " to " + iso(to) + " (production definitions; today's TRADING universe)");
        Map<String, String> uni = universe(false); List<String> err = Collections.synchronizedList(new ArrayList<>());
        S btc = fetchRange("BTCUSDT", from - 1424 * H, to); boolean[] up = regime(btc);
        Map<String, S> data = parallel(uni.keySet(), sym -> fetchOrNull(sym, from - 1424 * H, to), err);
        int hours = (int) ((to - from) / H) + 1; int[] elig = new int[hours]; int[][] cnt = new int[hours][3];
        List<String> ev = new ArrayList<>(); ev.add("bar_utc,symbol,rule,btc_filter_a1,first_hour_of_breakout,close,breakout_level,volume_z,median_daily_volume_usd_m");
        Set<String> blockedNew = new TreeSet<>();
        for (String sym : new TreeSet<>(data.keySet())) { S s = data.get(sym); int[] lastSig = {-9, -9, -9}; int e0 = s.idx(from);
            for (int e = e0 - 1; e <= s.idx(to); e++) { if (!s.ok(e)) continue; F f = feat(s, e, MIN_ADV);
                if (e >= e0 && f.elig) elig[e - e0]++;
                for (int v = 0; v < 3; v++) if (f.sig[v]) {
                    boolean first = lastSig[v] != e - 1; lastSig[v] = e; if (e < e0) continue; cnt[e - e0][v]++;
                    boolean a1 = up[btc.idx(s.time(e))];
                    ev.add(String.join(",", iso(s.time(e)), sym, RULE[v], a1 ? "ON" : "OFF", first ? "Y" : "N", g(f.close), g(f.rmax[v]), p(f.z), p(f.adv / 1e6)));
                    if (first && !a1) blockedNew.add("WL-" + iso(s.time(e)).substring(0, 13).replace("-", "").replace("T", "") + "-" + RULE[v] + "-" + sym); } } }
        Files.createDirectories(out); Files.write(out.resolve("rescan-breakouts.csv"), ev);
        List<String> hr = new ArrayList<>(); hr.add("bar_utc,btc_filter_a1,eligible,A,B,C");
        for (int i = 0; i < hours; i++) { long t = from + i * H; hr.add(String.join(",", iso(t), up[btc.idx(t)] ? "ON" : "OFF", String.valueOf(elig[i]), String.valueOf(cnt[i][0]), String.valueOf(cnt[i][1]), String.valueOf(cnt[i][2]))); }
        Files.write(out.resolve("rescan-hours.csv"), hr);
        sum.add(String.format(Locale.ROOT, "hours %d; coins %d; breakout coin-hours A %d B %d C %d; first-hour breakouts blocked by the BTC filter %d; data errors %s",
                hours, data.size(), Arrays.stream(cnt).mapToInt(x -> x[0]).sum(), Arrays.stream(cnt).mapToInt(x -> x[1]).sum(), Arrays.stream(cnt).mapToInt(x -> x[2]).sum(), blockedNew.size(), err.isEmpty() ? "none" : err));
        if (wl != null && Files.exists(wl)) { Set<String> have = new TreeSet<>(); for (Map<String, String> r : readCsv(wl)) have.add(r.getOrDefault("watch_id", ""));
            List<String> miss = new ArrayList<>(); for (String id : blockedNew) if (!have.contains(id)) miss.add(id);
            sum.add("watchlist check: " + blockedNew.size() + " blocked first-hour breakouts expected; missing from candidate-watchlist.csv " + miss.size() + (miss.isEmpty() ? "" : " " + miss)); }
        if (scans != null && Files.exists(scans)) { Pattern sp = Pattern.compile("survey: \\d+ scanned; (\\d+) eligible; \\d+ breakouts \\(A(\\d+) B(\\d+) C(\\d+)\\)"), fp = Pattern.compile("signals A(\\d+) B(\\d+) C(\\d+)");
            int compared = 0; List<String> bad = new ArrayList<>();
            for (Map<String, String> r : readCsv(scans)) { String md = r.getOrDefault("market_data_utc", ""); if (md.isEmpty()) continue; long tc; try { tc = bar(md); } catch (Exception e) { continue; }
                int i = (int) ((tc - H - from) / H); if (i < 0 || i >= hours) continue; String dsum = r.getOrDefault("decisions_summary", "");
                Matcher m = sp.matcher(dsum); int[] logged = null; int le = -1;
                if (m.find()) { le = Integer.parseInt(m.group(1)); logged = new int[]{Integer.parseInt(m.group(2)), Integer.parseInt(m.group(3)), Integer.parseInt(m.group(4))}; }
                else { Matcher m2 = fp.matcher(dsum); if (m2.find()) logged = new int[]{Integer.parseInt(m2.group(1)), Integer.parseInt(m2.group(2)), Integer.parseInt(m2.group(3))}; }
                if (logged == null) continue; compared++;
                if (!Arrays.equals(logged, cnt[i]) || (le >= 0 && le != elig[i])) bad.add(r.get("scan_id") + " logged " + (le >= 0 ? le + " eligible " : "") + Arrays.toString(logged) + " rescan " + elig[i] + " eligible " + Arrays.toString(cnt[i])); }
            sum.add("scan-row check: " + compared + " hours compared; differences " + bad.size() + (bad.isEmpty() ? "" : " " + bad.subList(0, Math.min(10, bad.size())))
                    + " (small eligible-count differences can come from coins listed or delisted since that hour)"); }
        sum.add(httpLine()); Files.write(out.resolve("summary.txt"), sum); sum.forEach(System.out::println);
    }

    // ================================================================== BANDS (research only)
    static void bands(long from, long to, long asOf, Path out, boolean all, boolean allowTest) throws Exception {
        if (!allowTest && from < TEST1 && to >= TEST0) throw new IllegalArgumentException("window overlaps the consumed test period 2024-07-01..2026-11-30; pass allow-test-period only for descriptive work");
        List<String> sum = new ArrayList<>(); sum.add(VERSION + " bands " + iso(from) + " to " + iso(to) + ", outcomes measured up to " + iso(asOf) + "; universe " + (all ? "TRADING + BREAK (delisted kept)" : "TRADING")
                + "; research only - no paper trades; the strategies keep the US$5M minimum");
        long end = Math.min(asOf, to + 336 * H);
        Map<String, String> uni = universe(all); List<String> err = Collections.synchronizedList(new ArrayList<>());
        S btc = fetchRange("BTCUSDT", from - 1424 * H, end); boolean[] up = regime(btc);
        AtomicInteger done = new AtomicInteger(); long t0 = System.currentTimeMillis();
        Map<String, List<String[]>> evs = parallel(uni.keySet(), sym -> {
            S s = fetchOrNull(sym, from - 1424 * H, end); double[] mx = max240(s); List<String[]> list = new ArrayList<>(); int[] lastSig = {-9, -9, -9};
            int e0 = Math.max(0, s.idx(from)), e1 = Math.min(s.n - 1, s.idx(to)), lastIdx = Math.min(s.n - 1, s.idx(asOf));
            for (int e = Math.max(0, e0 - 1); e <= e1; e++) { if (!s.ok(e) || !(s.c[e] > mx[e])) continue;
                F f = feat(s, e, 0); if (!f.base || !(f.adv >= BAND_LO[0])) continue;
                int band = f.adv >= BAND_LO[2] ? 2 : f.adv >= BAND_LO[1] ? 1 : 0;
                for (int v = 0; v < 3; v++) if (f.brk[v]) { boolean first = lastSig[v] != e - 1; lastSig[v] = e; if (!first || e < e0) continue;
                    Fw w = forward(s, e, slip(f), v, lastIdx); long t = s.time(e);
                    String rowTxt = String.join(",", iso(t), sym, RULE[v], BAND[band], up[btc.idx(t)] ? "ON" : "OFF", period(t), g(f.close), g(f.rmax[v]), p(f.z)) + liqVals(f, w) + fwVals(w);
                    double[] r = row(w, f); StringBuilder rb = new StringBuilder(); for (double x : r) rb.append(x).append(';');
                    list.add(new String[]{rowTxt, rb.toString(), sym, String.valueOf(band), String.valueOf(v), up[btc.idx(t)] ? "ON" : "OFF", period(t), String.valueOf(week(t))}); } }
            int k = done.incrementAndGet(); if (k % 50 == 0) System.err.printf(Locale.ROOT, "  %d/%d coins, %.0fs, %s%n", k, uni.size(), (System.currentTimeMillis() - t0) / 1000.0, httpLine());
            return list; }, err);
        List<String> rows = new ArrayList<>(); rows.add("signal_bar_utc,symbol,rule,volume_band,btc_filter_a1,period,close,breakout_level,volume_z" + liqCols() + fwCols());
        Map<String, Agg> agg = new TreeMap<>();
        for (String sym : new TreeSet<>(evs.keySet())) for (String[] e : evs.get(sym)) { rows.add(e[0]);
            String[] parts = e[1].split(";"); double[] r = new double[15]; for (int i = 0; i < 15; i++) r[i] = Double.parseDouble(parts[i]);
            String band = BAND[Integer.parseInt(e[3])], rule = RULE[Integer.parseInt(e[4])];
            for (String key : new String[]{e[6] + "\t" + band + "\t" + rule + "\tA1 " + e[5], e[6] + "\t" + band + "\t" + rule + "\tA1 any", e[6] + "\t" + band + "\tany rule\tA1 any"}) {
                Agg a = agg.computeIfAbsent(key, x -> new Agg()); a.rows.add(r); a.coins.add(sym); a.weeks.add(Long.parseLong(e[7])); } }
        Files.createDirectories(out); Files.write(out.resolve("volume-band-events.csv"), rows);
        List<String> tab = new ArrayList<>(); tab.add("period\tvolume_band\trule\tbtc_filter\t" + aggHeader());
        for (var en : agg.entrySet()) tab.add(en.getKey() + "\t" + aggRow(en.getValue()));
        Files.write(out.resolve("volume-band-summary.tsv"), tab);
        sum.add("coins in universe " + uni.size() + "; coins with data " + evs.size() + "; breakout episodes " + (rows.size() - 1) + "; data errors " + (err.isEmpty() ? "none" : err.size() + " " + err.subList(0, Math.min(5, err.size()))));
        sum.add("Episode = first hour a coin meets a rule's breakout condition (price above the N-day high with the volume z-score) with every eligibility check except the volume minimum; "
                + "volume band = 30-day median daily quote volume on that day. Costs: 0.10% fee per side + modelled slippage (Amendment 1 spread model, fitted on pairs >= US$1M/day, so the US$0.5-1M band is an extrapolation) + square-root impact for a US$2,000 order.");
        sum.addAll(tab); sum.add(httpLine()); Files.write(out.resolve("summary.txt"), sum); sum.forEach(System.out::println);
    }

    public static void main(String[] a) throws Exception {
        long t0 = System.currentTimeMillis();
        switch (a.length > 0 ? a[0] : "") {
            case "track" -> track(Path.of(a[1]), bar(a[2]), Path.of(a[3]));
            case "rescan" -> rescan(bar(a[1]), bar(a[2]), Path.of(a[3]), a.length > 4 ? Path.of(a[4]) : null, a.length > 5 ? Path.of(a[5]) : null);
            case "bands" -> bands(bar(a[1]), bar(a[2]), bar(a[3]), Path.of(a[4]), a.length > 5 && a[5].equals("all"), a.length > 6 && a[6].equals("allow-test-period"));
            default -> { System.err.println("usage: track <watchlist.csv> <asOfBar> <outDir> | rescan <fromBar> <toBar> <outDir> [watchlist.csv] [scans.csv] | bands <fromBar> <toBar> <asOfBar> <outDir> [current|all] [allow-test-period]"); System.exit(1); }
        }
        System.out.printf(Locale.ROOT, "done in %.1f s%n", (System.currentTimeMillis() - t0) / 1000.0);
    }
}
