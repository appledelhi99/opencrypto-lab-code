import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * OpenCrypto Lab - LiveScanner v0.1-EXP. Forward PAPER test of the Phase 2 frozen breakout rules (research/07).
 * UNVALIDATED EXPERIMENTAL STRATEGIES A, B, C: Phase 2 found no demonstrated edge. No real orders, no keys, no accounts. Plain Java 21.
 * Approved 2026-12-19 by the user: $10,000 paper per rule, max 5 positions, 20% per position, and an automatic pause of NEW paper
 * positions for a rule at a 20% drawdown (open positions still monitored; new signals still recorded as signal-only research trades).
 *   java LiveScanner.java scan <stateDir> <outDir> [asOfBarOpen e.g. 2026-11-28T14:00Z]   (asOf = historical replay/verification)
 *   java LiveScanner.java baseline <journalDir> <mondayDate>   (weekly audit baselines)   |   venues <BASE>...   (cross-check test)
 * stateDir holds open-positions.csv and portfolio-state.csv. outDir receives rows to append, new state files, notify.txt.
 * Data: data-api.binance.vision (1h klines, book, exchangeInfo); Coinbase or Kraken public 1h candles (independent cross-check).
 * Verified 2026-12-19 against the Phase 2 engine: 11/11 historical hours identical (BTC filter, signals, eligible set);
 * entry fills identical; 5/5 seeded exits identical (TARGET, STOP, TIME x3). Test hooks: LS_DEBUG, LS_ONLY (verification only).
 */
public class LiveScanner {
    static final String VER = "v0.1-EXP", API = "https://data-api.binance.vision/api/v3/", CB = "https://api.exchange.coinbase.com/products/", KR = "https://api.kraken.com/0/public/";
    static final double FEE = 0.001, POS_FRAC = 0.20, MIN_ADV = 5e6, TAX = 0.312, SPIKE = 0.15, COST_NOTIONAL = 2000, PAUSE_DD = 20;
    static final int MAX_POS = 5, W = 1000;
    static final long H = 3_600_000L;
    record V(String id, int n, double z, double tp, double sp, int timeH) {}
    static final V[] VARS = {new V("A", 55, 2, 0.30, 0.30, 336), new V("B", 55, 3, 0.30, 0.30, 168), new V("C", 10, 3, 0.30, 0.30, 336)};
    static final Set<String> EXCL = Set.of("BULL", "BEAR", "ETHBULL", "ETHBEAR", "EOSBULL", "EOSBEAR", "XRPBULL", "XRPBEAR", "BNBBULL", "BNBBEAR",
            "AEUR", "AUD", "BFUSD", "BKRW", "BUSD", "DAI", "EUR", "EURI", "FDUSD", "GBP", "PAX", "RLUSD", "RWUSD", "SUSD", "TUSD", "USD1", "USDC", "USDE",
            "USDP", "USDS", "USDSB", "USDSOLD", "UST", "USTC", "XUSD", "PAXG", "XAUT", "WBTC", "WBETH", "BETH", "BNSOL");
    static final String POS_H = "position_id,signal_id,strategy_version,symbol,exchange,pair,entry_utc,entry_price_sim,quantity,notional_usd,target_price,stop_price,expiry_utc,last_check_utc,last_price,unrealised_pct,mfe_pct,mae_pct,entry_observed_price,entry_bar_utc,slip_frac,funded";
    static final String ST_H = "strategy_version,cash_usd,equity_usd,peak_equity_usd,drawdown_pct,max_drawdown_pct,dd_warned_pct,open_funded,open_signal_only,signals,trades_closed,wins,sum_net_pct,sum_win_pct,sum_loss_pct,sum_net_after_tax_pct,sum_gross_pct,sum_hours,n_target,n_stop,n_time,n_data_end,funded_closed,realized_pnl_usd,paused,paused_utc,updated_utc";
    static final String CT_H = "trade_id,position_id,signal_id,strategy_version,symbol,exchange,pair,entry_utc,exit_utc,entry_price_sim,exit_price_sim,exit_reason,gross_pct,fees_pct,slippage_pct,net_pct,net_after_india_tax_pct,holding_hours,mfe_pct,mae_pct,funded,pnl_usd";
    static final String SG_H = "signal_id,strategy_version,status,symbol,exchange,pair,signal_utc,market_data_utc,observed_price,simulated_fill_price,target_pct,target_price,stop_price,invalidation,expiry_utc,liquidity_assessment,supporting_evidence,source_urls,key_uncertainties,notified_utc";
    static final HttpClient HC = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20)).build();
    static final List<String> ERR = Collections.synchronizedList(new ArrayList<>());
    static volatile int weight = 0;
    static boolean asOf;

    // ------------------------------------------------------------------ minimal JSON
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

    static String get(String url) throws Exception { return get(url, 4); }
    static String get(String url, int tries) throws Exception {
        String last = "";
        for (int a = 0; a < tries; a++) {
            HttpResponse<String> r;
            try { r = HC.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                    .header("User-Agent", "OpenCryptoResearchLab/0.1 (paper research)").GET().build(), HttpResponse.BodyHandlers.ofString());
            } catch (Exception e) { last = e.getClass().getSimpleName(); Thread.sleep(1500L * (a + 1)); continue; }
            r.headers().firstValue("x-mbx-used-weight-1m").ifPresent(v -> weight = Math.max(weight, Integer.parseInt(v)));
            if (r.statusCode() == 200) return r.body();
            last = "HTTP " + r.statusCode();
            if (r.statusCode() == 429 || r.statusCode() == 418 || r.statusCode() >= 500) { Thread.sleep(3000L * (a + 1)); continue; }
            break;
        }
        throw new RuntimeException(last + " | " + url.replace(API, ""));
    }

    // ------------------------------------------------------------------ hourly bars; index n-1 = decision bar T
    static final class Bars {
        final long t0; final int n; final double[] o, h, l, c, q;
        Bars(long tDecision, int n) { this.n = n; t0 = tDecision - (n - 1) * H; o = nan(n); h = nan(n); l = nan(n); c = nan(n); q = nan(n); }
        void put(Object json) {
            for (Object r0 : L(json)) { List<Object> r = L(r0); int i = (int) Math.floorDiv((long) d(r.get(0)) - t0, H);
                if (i < 0 || i >= n || !Double.isNaN(c[i])) continue;
                o[i] = d(r.get(1)); h[i] = d(r.get(2)); l[i] = d(r.get(3)); c[i] = d(r.get(4)); q[i] = d(r.get(7)); }
        }
        boolean ok(int i) { return i >= 0 && i < n && !Double.isNaN(c[i]); }
        int idx(long t) { return (int) Math.floorDiv(t - t0, H); }
        Bars cut() { return upTo(t0 + (n - 2) * H); }
        Bars upTo(long T) { int k = idx(T) + 1; Bars x = new Bars(T, k); // same history, ending at bar T
            System.arraycopy(o, 0, x.o, 0, k); System.arraycopy(h, 0, x.h, 0, k); System.arraycopy(l, 0, x.l, 0, k);
            System.arraycopy(c, 0, x.c, 0, k); System.arraycopy(q, 0, x.q, 0, k); return x; }
    }
    static double[] nan(int n) { double[] a = new double[n]; Arrays.fill(a, Double.NaN); return a; }
    static Bars fetch(String sym, long T, int n) throws Exception {
        Bars b = new Bars(T, n);
        b.put(J.parse(get(API + "klines?symbol=" + sym + "&interval=1h&limit=1000&endTime=" + (T + H - 1))));
        if (n > 1000) b.put(J.parse(get(API + "klines?symbol=" + sym + "&interval=1h&limit=" + (n - 1000) + "&endTime=" + (T - 1000 * H + H - 1))));
        return b;
    }
    static double openAt(String sym, long t) throws Exception { // open of the hourly bar starting at t (replay mode only)
        List<Object> r = L(J.parse(get(API + "klines?symbol=" + sym + "&interval=1h&limit=1&startTime=" + t)));
        if (r.isEmpty() || (long) d(L(r.get(0)).get(0)) != t) throw new RuntimeException("no bar " + sym + " " + iso(t));
        return d(L(r.get(0)).get(1));
    }

    // ------------------------------------------------------------------ universe + features (same definitions as Phase 2 Market/Signals)
    static final class F { boolean f1, elig; double adv, sigma, close, z, strength; double[] rmax = new double[VARS.length]; boolean[] sig = new boolean[VARS.length]; String why = ""; }

    static F features(Bars b, long T) {
        F f = new F(); int t = b.n - 1;
        int iD = (int) ((Math.floorDiv(T, 86_400_000L) * 86_400_000L - b.t0) / H); // 00:00 UTC of the decision day
        double[] dq = new double[32], dc = new double[32]; int[] dn = new int[32];
        for (int k = 1; k <= 31; k++) { int s0 = iD - 24 * k; double cl = Double.NaN, vq = 0; int nb = 0;
            for (int i = s0; i < s0 + 24; i++) if (b.ok(i)) { cl = b.c[i]; vq += b.q[i]; nb++; }
            dn[k] = nb; dq[k] = vq; dc[k] = cl; }
        int seg = -1, prev = -1; double prevC = Double.NaN;  // segments: gap > 168h or one-bar move > 10x
        for (int i = 0; i <= iD - 1; i++) { if (!b.ok(i)) continue;
            if (prev < 0 || i - prev - 1 > 168 || Math.abs(Math.log(b.c[i] / prevC)) > Math.log(10)) seg = i;
            prev = i; prevC = b.c[i]; }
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
        f.f1 = dn[1] > 0 && ageOk && bars >= 0.90 * 720 && f.adv >= MIN_ADV && !stable && !Double.isNaN(f.sigma);
        if (!f.f1) { f.why = dn[1] == 0 ? "no_trading_yesterday" : !ageOk ? "listed_under_30d" : bars < 648 ? "data_gaps" : f.adv < MIN_ADV ? "median_volume_under_5M" : stable ? "stable_like" : "no_volatility"; return f; }
        for (int i = t - 47; i <= t; i++) if (!b.ok(i)) { f.why = "missing_bar_48h"; return f; }
        f.elig = true; f.close = b.c[t]; f.strength = b.ok(t - 24) ? b.c[t] / b.c[t - 24] - 1 : 0;
        double[] v24 = new double[31];
        for (int k = 0; k <= 30; k++) { double s = 0; for (int i = t - 24 * k - 23; i <= t - 24 * k; i++) s += (i >= 0 && !Double.isNaN(b.q[i])) ? b.q[i] : 0; v24[k] = s; }
        double sv = 0, sv2 = 0; for (int k = 1; k <= 30; k++) { sv += v24[k]; sv2 += v24[k] * v24[k]; }
        double var = (sv2 - sv * sv / 30) / 29; f.z = var > 0 ? (v24[0] - sv / 30) / Math.sqrt(var) : Double.NaN;
        for (int vi = 0; vi < VARS.length; vi++) { int win = VARS[vi].n() * 24; double mx = Double.NEGATIVE_INFINITY; int valid = 0;
            for (int i = t - win; i < t; i++) if (b.ok(i)) { valid++; mx = Math.max(mx, b.h[i]); }
            f.rmax[vi] = (t - win >= 0 && valid >= 0.9 * win) ? mx : Double.NaN;
            f.sig[vi] = !Double.isNaN(f.rmax[vi]) && f.close > f.rmax[vi] && !Double.isNaN(f.z) && f.z >= VARS[vi].z(); }
        return f;
    }
    static double halfSpread(double adv) { // Phase 2 Amendment 1 live-book model (90th percentile)
        return adv > 0 ? Math.min(0.0025, Math.max(0.00005, 0.5 * Math.exp(2.061038253555153 - 0.6170644871787099 * Math.log(adv) + 1.28 * 0.9924164554339368))) : 0.0025;
    }
    static double slip(F f) { return halfSpread(f.adv) + ((f.adv > 0 && !Double.isNaN(f.sigma)) ? f.sigma * Math.sqrt(COST_NOTIONAL / f.adv) : 0.01); }
    static double maxJump(Bars b, int from, int to) { double mx = 0; for (int i = Math.max(1, from); i <= to; i++) if (b.ok(i) && b.ok(i - 1)) mx = Math.max(mx, b.h[i] / b.c[i - 1] - 1); return mx; }

    // independent second-venue check (Module F): Coinbase, else Kraken public 1h candles. It never changes a v0.1-EXP decision.
    static Map<Long, double[]> venueBars(String venue, String base, long T) throws Exception { // time -> {o,h,l,c}
        Map<Long, double[]> m = new HashMap<>();
        if (venue.equals("coinbase")) {
            for (Object r0 : L(J.parse(get(CB + base + "-USD/candles?granularity=3600&start=" + Instant.ofEpochMilli(T - 24 * H) + "&end=" + Instant.ofEpochMilli(T + H), 1)))) {
                List<Object> r = L(r0); m.put((long) d(r.get(0)) * 1000, new double[]{d(r.get(3)), d(r.get(2)), d(r.get(1)), d(r.get(4))}); } // [time, low, high, open, close, vol]
        } else {
            String kb = base.equals("BTC") ? "XBT" : base.equals("DOGE") ? "XDG" : base;
            Map<String, Object> j = M(J.parse(get(KR + "OHLC?pair=" + kb + "USD&interval=60&since=" + (T - 25 * H) / 1000, 1)));
            if (!L(j.get("error")).isEmpty()) throw new RuntimeException("not listed");
            for (var e : M(j.get("result")).entrySet()) if (!e.getKey().equals("last"))
                for (Object r0 : L(e.getValue())) { List<Object> r = L(r0); m.put((long) d(r.get(0)) * 1000, new double[]{d(r.get(1)), d(r.get(2)), d(r.get(3)), d(r.get(4))}); }
        }
        return m;
    }
    static String venueCheck(String base, long T, double binClose, double binJump) {
        StringBuilder fail = new StringBuilder();
        for (String venue : new String[]{"coinbase", "kraken"}) {
            try { Map<Long, double[]> m = venueBars(venue, base, T); double c = Double.NaN, jump = 0; long best = Long.MIN_VALUE;
                for (var e : m.entrySet()) { long ts = e.getKey(); if (ts > T) continue; if (ts > best) { best = ts; c = e.getValue()[3]; }
                    double[] p = m.get(ts - H); if (p != null && ts > T - 24 * H) jump = Math.max(jump, e.getValue()[1] / p[3] - 1); }
                if (Double.isNaN(c) || T - best > 2 * H) { fail.append(venue).append(": no recent candles; "); continue; }
                String s = String.format(Locale.ROOT, "%s close %s (%+.2f%% vs binance)", venue, f6(c), (c / binClose - 1) * 100);
                if (binJump > SPIKE) s += String.format(Locale.ROOT, "; max 1h jump binance %.1f%% %s %.1f%%%s", binJump * 100, venue, jump * 100, jump >= binJump / 2 ? "" : " UNCONFIRMED");
                return s;
            } catch (Exception e) { fail.append(venue).append(": ").append(String.valueOf(e.getMessage()).split(" \\| ")[0]).append("; "); }
        }
        return "no second-venue data (" + fail.toString().trim() + ")";
    }
    static boolean unconfirmed(String s) { return s.contains("UNCONFIRMED") || s.startsWith("no second-venue"); }

    // ------------------------------------------------------------------ CSV helpers (journal fields never contain commas)
    static List<Map<String, String>> readCsv(Path p) throws Exception {
        List<Map<String, String>> out = new ArrayList<>(); if (!Files.exists(p)) return out;
        List<String> ls = Files.readAllLines(p); if (ls.isEmpty()) return out; String[] hd = ls.get(0).split(",", -1);
        for (String l : ls.subList(1, ls.size())) { if (l.isBlank()) continue; String[] v = l.split(",", -1); Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < hd.length; i++) m.put(hd[i], i < v.length ? v[i] : ""); out.add(m); }
        return out;
    }
    static String row(String header, Map<String, String> m) { StringJoiner j = new StringJoiner(","); for (String k : header.split(",")) j.add(m.getOrDefault(k, "")); return j.toString(); }
    static String iso(long ms) { return Instant.ofEpochMilli(ms).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString().replace(":00:00Z", ":00Z"); }
    static long parse(String s) { return Instant.parse(s.matches(".*T\\d\\d:\\d\\dZ") ? s.replace("Z", ":00Z") : s).toEpochMilli(); }
    static String f6(double x) { return Double.isNaN(x) ? "" : x == Math.rint(x) && Math.abs(x) < 1e15 ? String.valueOf((long) x) : String.format(Locale.ROOT, "%.8g", x); }
    static String p2(double x) { return Double.isNaN(x) || Double.isInfinite(x) ? "" : String.format(Locale.ROOT, "%.2f", x); }
    static double num(Map<String, String> m, String k) { String v = m.get(k); return v == null || v.isBlank() ? 0 : Double.parseDouble(v); }
    static String clean(String s) { return s.replace(',', ';').replace('\n', ' '); }
    static void add(Map<String, String> s, String k, double v) { s.put(k, f6(num(s, k) + v)); }

    static Map<String, String> universe() throws Exception { // TRADING USDT spot pairs minus pre-registered exclusions -> base asset
        Map<String, String> base = new TreeMap<>();
        for (Object s0 : L(M(J.parse(get(API + "exchangeInfo?permissions=SPOT"))).get("symbols"))) { Map<String, Object> s = M(s0);
            if (!"USDT".equals(s.get("quoteAsset")) || !"TRADING".equals(s.get("status"))) continue;
            String ba = (String) s.get("baseAsset"); boolean tok = false;
            for (Object ps : L(s.getOrDefault("permissionSets", List.of()))) for (Object g : L(ps)) if ("TRD_GRP_261".equals(g)) tok = true;
            if (!tok && !EXCL.contains(ba)) base.put((String) s.get("symbol"), ba); }
        String only = System.getenv("LS_ONLY"); // test hook: restrict the universe (verification runs only)
        if (only != null) base.keySet().retainAll(Set.of(only.split(";")));
        return base;
    }
    static Map<String, Bars> fetchAll(Collection<String> syms, long T, int n) throws Exception {
        ExecutorService ex = Executors.newFixedThreadPool(8); Map<String, Bars> bars = new ConcurrentHashMap<>(); List<Future<?>> fs = new ArrayList<>();
        for (String s : syms) fs.add(ex.submit(() -> { try { bars.put(s, fetch(s, T, n)); } catch (Exception e) { ERR.add(s + " " + e.getMessage()); } return null; }));
        for (Future<?> f : fs) f.get(); ex.shutdown(); return bars;
    }

    // ================================================================== SCAN
    static void scan(Path st, Path out, String asOfArg) throws Exception {
        String rs = System.getenv("RUN_START"); // session start time from the scheduled run (for delay tracking)
        long started = rs != null && !rs.isBlank() ? parse(rs.trim()) : System.currentTimeMillis();
        asOf = asOfArg != null;
        long server = (long) d(M(J.parse(get(API + "time"))).get("serverTime"));
        long T = asOf ? parse(asOfArg) : Math.floorDiv(server, H) * H - H, TC = T + H;
        String tag = iso(T).substring(0, 13).replace("-", "").replace("T", "");
        String now = iso(asOf ? TC + 5 * 60_000L : System.currentTimeMillis());
        Map<String, String> base = universe();
        Bars btc = fetch("BTCUSDT", T, 1400);          // A1: BTC close > 1,200-hour average (forward-filled)
        double[] ff = new double[btc.n]; double lastC = Double.NaN, sum = 0; int cnt = 0;
        for (int i = 0; i < btc.n; i++) { if (btc.ok(i)) lastC = btc.c[i]; ff[i] = lastC; }
        for (int i = btc.n - 1200; i < btc.n; i++) if (!Double.isNaN(ff[i])) { sum += ff[i]; cnt++; }
        double sma = sum / 1200, btcNow = ff[btc.n - 1]; boolean regime = cnt == 1200 && btcNow > sma;
        Map<String, Bars> bars = fetchAll(base.keySet(), T, W);
        Map<String, F> feat = new TreeMap<>(); int elig = 0;
        for (var en : bars.entrySet()) { F f = features(en.getValue(), T); feat.put(en.getKey(), f); if (f.elig) elig++; }
        for (var en : feat.entrySet()) { F f = en.getValue(); if (!f.elig) continue; Bars b = bars.get(en.getKey()); // 55-day highs need 1,400 bars
            double mx = Double.NEGATIVE_INFINITY; for (int i = 0; i < b.n - 1; i++) if (b.ok(i)) mx = Math.max(mx, b.h[i]);
            if (f.close > mx) try { Bars b2 = fetch(en.getKey(), T, 1400); F f2 = features(b2, T); f.rmax = f2.rmax; f.sig = f2.sig; bars.put(en.getKey(), b2); } catch (Exception e) { ERR.add(en.getKey() + " 55d " + e.getMessage()); } }
        if (System.getenv("LS_DEBUG") != null) {
            List<String> f1 = new ArrayList<>(); for (var en : feat.entrySet()) if (en.getValue().f1) f1.add(en.getKey());
            Files.writeString(Path.of("/tmp/ls-f1-" + iso(T).substring(0, 13) + ".txt"), String.join("\n", f1) + "\n");
            Files.writeString(Path.of("/tmp/ls-universe.txt"), String.join("\n", base.keySet()) + "\n");
            StringBuilder sb = new StringBuilder("DEBUG " + iso(T) + " regime=" + regime);
            for (int vi = 0; vi < VARS.length; vi++) { TreeSet<String> ss = new TreeSet<>(); for (var en : feat.entrySet()) if (en.getValue().elig && en.getValue().sig[vi]) ss.add(en.getKey()); sb.append(' ').append(VARS[vi].id()).append(ss); }
            System.out.println(sb);
        }
        long staleMin = (server - TC) / 60000;
        boolean dataBad = bars.size() < 0.9 * base.size() || (!asOf && staleMin > 90);

        // ---------------- state
        Map<String, Map<String, String>> state = new LinkedHashMap<>();
        for (Map<String, String> r : readCsv(st.resolve("portfolio-state.csv"))) state.put(r.get("strategy_version"), r);
        for (V v : VARS) state.computeIfAbsent(VER + "/" + v.id(), k -> { Map<String, String> m = new LinkedHashMap<>(); for (String c : ST_H.split(",")) m.put(c, "0");
            m.put("strategy_version", k); m.put("cash_usd", "10000"); m.put("equity_usd", "10000"); m.put("peak_equity_usd", "10000"); m.put("updated_utc", ""); return m; });
        List<Map<String, String>> keep = new ArrayList<>();
        List<String> sigRows = new ArrayList<>(), closedRows = new ArrayList<>(), watchRows = new ArrayList<>(), rejRows = new ArrayList<>(), notes = new ArrayList<>();
        String src = API + "klines?interval=1h&symbol=";

        // ---------------- 1) review open positions: stop first, then target (limit), time stop, data end
        for (Map<String, String> p : readCsv(st.resolve("open-positions.csv"))) {
            String sym = p.get("symbol"), ver = p.get("strategy_version"), vid = ver.substring(ver.length() - 1); boolean funded = "1".equals(p.get("funded"));
            Bars b = bars.get(sym);
            if (b == null && base.containsKey(sym)) { try { b = fetch(sym, T, W); bars.put(sym, b); } catch (Exception e) { ERR.add(sym + " " + e.getMessage()); } }
            double entry = num(p, "entry_price_sim"), obs = num(p, "entry_observed_price"), sl = num(p, "slip_frac"), qty = num(p, "quantity"), notional = num(p, "notional_usd");
            double tgt = num(p, "target_price"), stp = num(p, "stop_price"), mfe = num(p, "mfe_pct") / 100, mae = num(p, "mae_pct") / 100, lastPx = num(p, "last_price");
            long eBar = parse(p.get("entry_bar_utc")), chk = parse(p.get("last_check_utc")), exp = parse(p.get("expiry_utc"));
            String reason = null; double raw = Double.NaN, fill = Double.NaN; long exitBar = 0, exitTime = 0;
            if (b != null) {
                for (long tb = Math.max(eBar, chk + H); tb <= T && tb < exp; tb += H) { int i = b.idx(tb); if (!b.ok(i)) continue;
                    lastPx = b.c[i]; boolean eb = tb == eBar && !asOf; // live: the entry hour began before our entry -> stop check only
                    if (!eb) { mfe = Math.max(mfe, b.h[i] / entry - 1); mae = Math.min(mae, b.l[i] / entry - 1); }
                    if (!eb && b.o[i] <= stp) { reason = "STOP"; raw = b.o[i]; fill = raw * (1 - sl); exitBar = tb; break; }
                    if (b.l[i] <= stp) { reason = "STOP"; raw = stp; fill = stp * (1 - sl); exitBar = tb; break; }
                    if (!eb && b.h[i] >= tgt) { reason = "TARGET"; raw = tgt; fill = tgt; exitBar = tb; break; } }
                exitTime = exitBar;
                int li = -1; for (int i = b.n - 1; i >= 0; i--) if (b.ok(i)) { li = i; break; }
                long lastBar = li >= 0 ? b.t0 + li * H : 0;
                if (reason == null && (li < 0 || T - lastBar > 72 * H)) { reason = "DATA_END"; raw = li >= 0 ? b.c[li] : entry; fill = raw * (1 - sl); exitBar = exitTime = lastBar; }
                if (reason == null && TC >= exp) { // time stop: sell at the open of the expiry hour (live: mid price now)
                    try { if (asOf) raw = openAt(sym, exp);
                          else { Map<String, Object> bk = M(J.parse(get(API + "ticker/bookTicker?symbol=" + sym))); raw = (d(bk.get("bidPrice")) + d(bk.get("askPrice"))) / 2; } }
                    catch (Exception e) { raw = li >= 0 ? b.c[li] : entry; ERR.add(sym + " time-stop price fallback"); }
                    reason = "TIME"; fill = raw * (1 - sl); exitBar = exp; exitTime = asOf ? exp : System.currentTimeMillis(); }
            } else if (!base.containsKey(sym)) { reason = "DATA_END"; raw = lastPx > 0 ? lastPx : entry; fill = raw * (1 - sl); exitBar = exitTime = chk; ERR.add(sym + " no longer trading"); }
            else ERR.add(sym + " no data; position kept");
            Map<String, String> s = state.get(ver);
            if (reason != null) {
                double net = fill * (1 - FEE) / (entry * (1 + FEE)) - 1, gross = raw / obs - 1, taxable = (fill / entry - 1) / (1 + FEE), after = net - TAX * Math.max(0, taxable);
                double hours = (exitBar - eBar) / (double) H + (reason.equals("TIME") ? 0 : 1), pnl = 0;
                if (funded) { double proceeds = qty * fill * (1 - FEE); pnl = proceeds - notional; add(s, "cash_usd", proceeds); add(s, "realized_pnl_usd", pnl); add(s, "funded_closed", 1); }
                add(s, "trades_closed", 1); add(s, "wins", net > 0 ? 1 : 0); add(s, "sum_net_pct", net * 100); add(s, net > 0 ? "sum_win_pct" : "sum_loss_pct", net * 100);
                add(s, "sum_net_after_tax_pct", after * 100); add(s, "sum_gross_pct", gross * 100); add(s, "sum_hours", hours);
                add(s, "n_" + reason.toLowerCase(Locale.ROOT), 1);
                Map<String, String> c = new LinkedHashMap<>(Map.of("trade_id", p.get("position_id").replace("POS", "TRD"), "position_id", p.get("position_id"), "signal_id", p.get("signal_id"),
                        "strategy_version", ver, "symbol", sym, "exchange", "Binance", "pair", p.get("pair"), "entry_utc", p.get("entry_utc"), "exit_utc", iso(exitTime), "entry_price_sim", f6(entry)));
                c.putAll(Map.of("exit_price_sim", f6(fill), "exit_reason", reason, "gross_pct", p2(gross * 100), "fees_pct", "0.20", "slippage_pct", p2(((entry / obs - 1) + (1 - fill / raw)) * 100),
                        "net_pct", p2(net * 100), "net_after_india_tax_pct", p2(after * 100), "holding_hours", String.valueOf(Math.round(hours)), "mfe_pct", p2(mfe * 100), "mae_pct", p2(mae * 100)));
                c.put("funded", funded ? "1" : "0"); c.put("pnl_usd", funded ? p2(pnl) : "0");
                closedRows.add(row(CT_H, c));
                Map<String, String> g = new LinkedHashMap<>(Map.of("signal_id", p.get("signal_id").replace("-BUY", "-SELL"), "strategy_version", ver, "status", "PAPER SELL", "symbol", sym,
                        "exchange", "Binance", "pair", p.get("pair"), "signal_utc", now, "market_data_utc", iso(TC), "observed_price", f6(raw), "simulated_fill_price", f6(fill)));
                g.putAll(Map.of("target_pct", "30", "target_price", f6(tgt), "stop_price", f6(stp), "invalidation", "exit " + reason, "supporting_evidence",
                        clean(String.format(Locale.ROOT, "exit %s; net %.2f%% (after India tax %.2f%%); held %d h; %s", reason, net * 100, after * 100, Math.round(hours), funded ? "funded" : "signal only")),
                        "source_urls", src + sym, "key_uncertainties", "paper fill from 1h bars + cost model", "notified_utc", "PENDING"));
                sigRows.add(row(SG_H, g));
                notes.add(String.format(Locale.ROOT, "PAPER SELL %s %s %s net %+.1f%% (after tax %+.1f%%)%s", vid, sym, reason, net * 100, after * 100, funded ? "" : " [signal only]"));
            } else {
                if (b != null && funded && !asOf) { double jm = maxJump(b, b.idx(Math.max(eBar, chk)) + 1, b.n - 1);
                    if (jm > SPIKE) { String cb = venueCheck(base.get(sym), T, b.c[b.n - 1], jm); if (unconfirmed(cb)) notes.add("MANIPULATION WARNING (held) " + vid + " " + sym + ": " + cb); } }
                if (b != null) { p.put("last_check_utc", iso(T)); p.put("last_price", f6(lastPx)); p.put("unrealised_pct", p2((lastPx / entry - 1) * 100)); p.put("mfe_pct", p2(mfe * 100)); p.put("mae_pct", p2(mae * 100)); }
                keep.add(p); // without data the position is kept unchanged and re-checked from the same hour next run
            }
        }

        // ---------------- 1b) drawdown check before new entries: at -20% or worse a rule is paused for NEW paper positions (sticky until the user resumes it)
        for (V v : VARS) { String ver = VER + "/" + v.id(); Map<String, String> s = state.get(ver); double eq = num(s, "cash_usd");
            for (Map<String, String> r : keep) if (r.get("strategy_version").equals(ver) && "1".equals(r.get("funded"))) eq += num(r, "quantity") * num(r, "last_price");
            double peak = Math.max(num(s, "peak_equity_usd"), eq), dd = (eq / peak - 1) * 100;
            if (dd <= -PAUSE_DD && !"1".equals(s.get("paused"))) { s.put("paused", "1"); s.put("paused_utc", now);
                notes.add(String.format(Locale.ROOT, "PORTFOLIO WARNING %s drawdown %.1f%% (equity $%.0f, peak $%.0f): NEW paper positions PAUSED until you resume; open positions still monitored; signals still recorded", v.id(), dd, eq, peak)); } }

        // ---------------- 2) new signals -> PAPER BUY (funded or signal-only) / WATCHLIST (A1 off); ignored while a trade is open
        int[] nsig = new int[VARS.length]; int ignored = 0, buys = 0, fundedBuys = 0;
        for (int vi = 0; vi < VARS.length; vi++) { V v = VARS[vi]; String ver = VER + "/" + v.id(); final int fvi = vi; Map<String, String> s = state.get(ver);
            List<String> cands = new ArrayList<>(); for (var en : feat.entrySet()) if (en.getValue().elig && en.getValue().sig[fvi]) cands.add(en.getKey());
            cands.sort((x, y) -> Double.compare(feat.get(y).strength, feat.get(x).strength)); nsig[vi] = cands.size();
            for (String sym : cands) { F f = feat.get(sym); String pair = sym.replace("USDT", "/USDT");
                if (keep.stream().anyMatch(r -> r.get("strategy_version").equals(ver) && r.get("symbol").equals(sym))) { ignored++; continue; }
                String ev = String.format(Locale.ROOT, "1h close %s above %d-day high %s; 24h volume z %.2f (min %.0f); 24h return %+.1f%%; BTC %s 1200h avg (%.0f vs %.0f)",
                        f6(f.close), v.n(), f6(f.rmax[vi]), f.z, v.z(), f.strength * 100, regime ? "above" : "below", btcNow, sma);
                if (!regime || dataBad) { F pf = features(bars.get(sym).cut(), T - H);
                    if (!(pf.elig && pf.sig[vi])) watchRows.add(String.join(",", "WL-" + tag + "-" + v.id() + "-" + sym, now, ver, sym, "Binance", pair,
                            clean((dataBad ? "breakout seen but data incomplete; " : "breakout seen but BTC trend filter off; ") + ev), src + sym, "entries need BTC above its 1200h average", iso(TC + 24 * H), "OPEN"));
                    continue; }
                double obs, sp = Double.NaN;
                try { if (asOf) obs = openAt(sym, TC);
                      else { Map<String, Object> bk = M(J.parse(get(API + "ticker/bookTicker?symbol=" + sym))); double bid = d(bk.get("bidPrice")), ask = d(bk.get("askPrice")); obs = (bid + ask) / 2; sp = (ask - bid) / obs; } }
                catch (Exception e) { rejRows.add(String.join(",", "REJ-" + tag + "-" + v.id() + "-" + sym, now, ver, sym, "Binance", pair, "NO_PRICE", clean(ev + "; " + e.getMessage()), src + sym)); continue; }
                double sl = slip(f), fill = obs * (1 + sl), tgt = fill * (1 + v.tp()), stp = fill * (1 - v.sp());
                long eBar = TC, exp = eBar + v.timeH() * H;
                double eq = num(s, "cash_usd"); long open = 0;
                for (Map<String, String> r : keep) if (r.get("strategy_version").equals(ver) && "1".equals(r.get("funded"))) { eq += num(r, "quantity") * num(r, "last_price"); open++; }
                double cash = num(s, "cash_usd"), notional = Math.min(Math.min(POS_FRAC * eq, 0.01 * f.adv / 24), cash);
                String rej = "1".equals(s.get("paused")) ? "VARIANT_PAUSED" : open >= MAX_POS ? "MAX_5_POSITIONS" : notional < 10 ? "NO_CASH" : null;
                boolean funded = rej == null; if (!funded) notional = 0;
                double qty = funded ? notional / (fill * (1 + FEE)) : 0;
                String id = "SIG-" + tag + "-" + v.id() + "-" + sym + "-BUY";
                Bars b = bars.get(sym); double jm = maxJump(b, b.n - 24, b.n - 1);
                String cb = venueCheck(base.get(sym), T, f.close, jm);
                if (jm > SPIKE && unconfirmed(cb)) {
                    notes.add("MANIPULATION WARNING " + v.id() + " " + sym + ": " + cb + " (warning only; v0.1-EXP rules unchanged)");
                    sigRows.add(String.join(",", id.replace("-BUY", "-MW"), ver, "MANIPULATION WARNING", sym, "Binance", pair, now, iso(TC), f6(f.close), "", "", "", "", "review", "",
                            "", clean("1h jump " + p2(jm * 100) + "% in last 24h; " + cb), src + sym + " ; second venue: coinbase/kraken public candles", "warning only", "PENDING")); }
                String liq = clean(String.format(Locale.ROOT, "median daily volume $%.1fM; %s; modelled cost %.2f%% per side; %s", f.adv / 1e6,
                        Double.isNaN(sp) ? "replay: next-hour open used" : String.format(Locale.ROOT, "book spread now %.1f bp", sp * 1e4), sl * 100,
                        funded ? String.format(Locale.ROOT, "paper size $%.0f = %.2f%% of median hourly volume", notional, notional / (f.adv / 24) * 100) : "signal only - not funded (" + rej + ")"));
                Map<String, String> g = new LinkedHashMap<>(Map.of("signal_id", id, "strategy_version", ver, "status", "PAPER BUY", "symbol", sym, "exchange", "Binance", "pair", pair,
                        "signal_utc", now, "market_data_utc", iso(TC), "observed_price", f6(obs), "simulated_fill_price", f6(fill)));
                g.putAll(Map.of("target_pct", "30", "target_price", f6(tgt), "stop_price", f6(stp), "invalidation", clean("stop " + f6(stp) + " (-30%) or time stop"), "expiry_utc", iso(exp),
                        "liquidity_assessment", liq, "supporting_evidence", clean(ev + "; " + cb), "source_urls", src + sym,
                        "key_uncertainties", "UNVALIDATED EXPERIMENTAL rule (Phase 2: no demonstrated edge); most breakouts fail; hourly checks only", "notified_utc", "PENDING"));
                sigRows.add(row(SG_H, g));
                Map<String, String> p = new LinkedHashMap<>(Map.of("position_id", id.replace("SIG", "POS").replace("-BUY", ""), "signal_id", id, "strategy_version", ver, "symbol", sym,
                        "exchange", "Binance", "pair", pair, "entry_utc", now, "entry_price_sim", f6(fill), "quantity", f6(qty), "notional_usd", p2(notional)));
                p.putAll(Map.of("target_price", f6(tgt), "stop_price", f6(stp), "expiry_utc", iso(exp), "last_check_utc", iso(T), "last_price", f6(obs), "unrealised_pct", "0",
                        "mfe_pct", "0", "mae_pct", "0", "entry_observed_price", f6(obs), "entry_bar_utc", iso(eBar)));
                p.put("slip_frac", f6(sl)); p.put("funded", funded ? "1" : "0");
                keep.add(p); add(s, "signals", 1); buys++;
                if (funded) { add(s, "cash_usd", -notional); fundedBuys++; }
                else rejRows.add(String.join(",", "REJ-" + tag + "-" + v.id() + "-" + sym, now, ver, sym, "Binance", pair, "NOT_FUNDED_" + rej, clean("signal recorded and tracked as signal-only trade; " + ev), src + sym));
                notes.add(String.format(Locale.ROOT, "PAPER BUY %s %s at %s (target %s / stop %s / time stop %s)%s", v.id(), sym, f6(fill), f6(tgt), f6(stp), iso(exp),
                        funded ? String.format(Locale.ROOT, " paper $%.0f", notional) : " [signal only: " + rej + "]"));
            } }

        // ---------------- 3) equity, further drawdown warnings (-35%, -50%), outputs
        StringBuilder eqs = new StringBuilder(); List<String> stRows = new ArrayList<>();
        for (V v : VARS) { String ver = VER + "/" + v.id(); Map<String, String> s = state.get(ver); double eq = num(s, "cash_usd"); int of = 0, os = 0;
            for (Map<String, String> r : keep) if (r.get("strategy_version").equals(ver)) { if ("1".equals(r.get("funded"))) { eq += num(r, "quantity") * num(r, "last_price"); of++; } else os++; }
            double peak = Math.max(num(s, "peak_equity_usd"), eq), dd = (eq / peak - 1) * 100, warned = num(s, "dd_warned_pct");
            if (eq >= peak) warned = 0;
            for (double lvl : new double[]{35, 50}) if (-dd >= lvl && warned < lvl) { warned = lvl; notes.add(String.format(Locale.ROOT, "PORTFOLIO WARNING %s drawdown %.1f%% (equity $%.0f, peak $%.0f)", v.id(), dd, eq, peak)); }
            s.put("equity_usd", p2(eq)); s.put("peak_equity_usd", p2(peak)); s.put("drawdown_pct", p2(dd)); s.put("max_drawdown_pct", p2(Math.min(num(s, "max_drawdown_pct"), dd)));
            s.put("dd_warned_pct", p2(warned)); s.put("open_funded", String.valueOf(of)); s.put("open_signal_only", String.valueOf(os)); s.put("updated_utc", iso(TC));
            stRows.add(row(ST_H, s)); eqs.append(v.id()).append(String.format(Locale.ROOT, "=$%.0f/%d", eq, of)).append(' '); }
        if (dataBad) notes.add("DATA UNAVAILABLE: got " + bars.size() + " of " + base.size() + " pairs; newest bar " + staleMin + " min old; no new entries this hour");
        String decision = dataBad ? "DATA UNAVAILABLE" : (buys + closedRows.size()) > 0 ? "SIGNALS" : keep.isEmpty() ? "NO TRADE" : "HOLD";
        StringBuilder paused = new StringBuilder(); for (V v : VARS) if ("1".equals(state.get(VER + "/" + v.id()).get("paused"))) paused.append(v.id());
        String summary = String.format(Locale.ROOT, "%s; A1 %s (BTC %.0f vs 1200h avg %.0f); signals A%d B%d C%d; buys %d (funded %d); sells %d; watch %d; ignored-while-held %d; open %d; equity %s; paused %s; api weight %d",
                decision, regime ? "ON" : "OFF", btcNow, sma, nsig[0], nsig[1], nsig[2], buys, fundedBuys, closedRows.size(), watchRows.size(), ignored, keep.size(), eqs.toString().trim(),
                paused.length() == 0 ? "none" : paused, weight);
        long sched = Math.floorDiv(started, H) * H + 5 * 60_000L;
        String scanRow = String.join(",", "SCAN-" + tag, iso(started), iso(System.currentTimeMillis()), asOf ? "replay" : iso(sched), VER,
                "binance data-api 1h klines+book; coinbase/kraken candles (cross-check)", iso(TC), String.valueOf(bars.size()), String.valueOf(elig), String.valueOf(nsig[0] + nsig[1] + nsig[2]), clean(summary),
                clean(String.join(" | ", ERR.subList(0, Math.min(4, ERR.size()))) + (ERR.size() > 4 ? " +" + (ERR.size() - 4) + " more" : "")));
        Files.createDirectories(out);
        Files.writeString(out.resolve("scan-row.csv"), scanRow + "\n");
        for (var e : Map.of("paper-signals.add.csv", sigRows, "closed-trades.add.csv", closedRows, "candidate-watchlist.add.csv", watchRows, "rejected-candidates.add.csv", rejRows).entrySet())
            Files.writeString(out.resolve(e.getKey()), e.getValue().isEmpty() ? "" : String.join("\n", e.getValue()) + "\n");
        List<String> pr = new ArrayList<>(); for (Map<String, String> p : keep) pr.add(row(POS_H, p));
        Files.writeString(out.resolve("open-positions.csv"), POS_H + "\n" + (pr.isEmpty() ? "" : String.join("\n", pr) + "\n"));
        Files.writeString(out.resolve("portfolio-state.csv"), ST_H + "\n" + String.join("\n", stRows) + "\n");
        Files.writeString(out.resolve("notify.txt"), notes.isEmpty() ? "" : String.join("\n", notes) + "\n");
        String line = "bar " + iso(T) + " closed " + iso(TC) + "; pairs " + bars.size() + "/" + base.size() + "; eligible " + elig + "; " + summary + "\n";
        Files.writeString(out.resolve("summary.txt"), line); System.out.print(line);
    }

    // ================================================================== BASELINES for the weekly audit (same universe, costs and exit rules)
    static double[] simTrade(Bars b, long T, V v, double sl) { // entry at the open after bar T; returns {net, open(1)/closed(0)}
        int e = b.idx(T) + 1; if (!b.ok(e) && e < b.n) return null; if (e >= b.n) return null;
        double fill = b.o[e] * (1 + sl), tgt = fill * (1 + v.tp()), stp = fill * (1 - v.sp()), exit = Double.NaN; int last = e, tb = e + v.timeH();
        for (int k = e; k < b.n; k++) {
            if (k == tb) { if (b.ok(k)) { exit = b.o[k] * (1 - sl); break; } tb++; } // a missing hour at the time stop: sell at the next open
            if (!b.ok(k)) continue; last = k;
            if (b.o[k] <= stp) { exit = b.o[k] * (1 - sl); break; }
            if (b.l[k] <= stp) { exit = stp * (1 - sl); break; }
            if (b.h[k] >= tgt) { exit = tgt; break; } }
        boolean open = Double.isNaN(exit); if (open) exit = b.c[last] * (1 - sl);
        return new double[]{exit * (1 - FEE) / (fill * (1 + FEE)) - 1, open ? 1 : 0};
    }
    static void baseline(Path dir, String monday) throws Exception {
        long W0 = parse(monday + "T00:00Z"), server = (long) d(M(J.parse(get(API + "time"))).get("serverTime"));
        long last = Math.min(W0 + 168 * H, Math.floorDiv(server, H) * H) - H; // last closed hourly bar inside the week
        Map<String, String> base = universe(); Map<String, Bars> bars = fetchAll(base.keySet(), last, 1400);
        List<String> out = new ArrayList<>();
        Bars btc = bars.get("BTCUSDT"); int i0 = btc.idx(W0);
        out.add(String.format(Locale.ROOT, "Week %s 00:00Z to %s close (%d hourly bars)", monday, iso(last), (last - W0) / H + 1));
        out.add(String.format(Locale.ROOT, "BTC buy-and-hold: %+.2f%%", (btc.c[btc.n - 1] / btc.o[i0] - 1) * 100));
        List<String> e0 = new ArrayList<>(); double ew = 0;
        for (var en : bars.entrySet()) { Bars b = en.getValue(); if (b.idx(W0 - H) < 0) continue; F f = features(b.upTo(W0 - H), W0 - H);
            if (f.elig && b.ok(b.idx(W0)) && b.ok(b.n - 1)) { e0.add(en.getKey()); ew += b.c[b.n - 1] / b.o[b.idx(W0)] - 1; } }
        out.add(String.format(Locale.ROOT, "Equal-weight basket of the %d coins eligible at the week start: %+.2f%%", e0.size(), e0.isEmpty() ? 0 : ew / e0.size() * 100));
        List<long[]> sig = new ArrayList<>(); List<String> sigSym = new ArrayList<>(); // {T, variant index}
        Path ps = dir.resolve("paper-signals.csv");
        for (Map<String, String> r : readCsv(ps)) { if (!"PAPER BUY".equals(r.get("status"))) continue; String[] p = r.get("signal_id").split("-");
            long T = parse(p[1].substring(0, 4) + "-" + p[1].substring(4, 6) + "-" + p[1].substring(6, 8) + "T" + p[1].substring(8, 10) + ":00Z");
            if (T < W0 - H || T >= W0 + 167 * H) continue; sig.add(new long[]{T, "ABC".indexOf(p[2])}); sigSym.add(p[3]); }
        if (sig.isEmpty()) { out.add("Signals this week: 0 - random-entry baseline not applicable"); }
        else {
            double realSum = 0; int realOpen = 0, nReal = 0; Map<Long, List<String>> eligAt = new HashMap<>(); Map<String, Double> slipAt = new HashMap<>();
            for (int k = 0; k < sig.size(); k++) { long T = sig.get(k)[0]; V v = VARS[(int) sig.get(k)[1]];
                List<String> el = eligAt.computeIfAbsent(T, t -> { List<String> l = new ArrayList<>(); for (var en : bars.entrySet()) { Bars b = en.getValue(); if (b.idx(t) < 750) continue;
                    F f = features(b.upTo(t), t); if (f.elig) { l.add(en.getKey()); slipAt.put(en.getKey() + "@" + t, slip(f)); } } Collections.sort(l); return l; });
                Bars b = bars.get(sigSym.get(k)); Double sl = slipAt.get(sigSym.get(k) + "@" + T); if (b == null || sl == null) continue;
                double[] r = simTrade(b, T, v, sl); if (r == null) continue; realSum += r[0]; realOpen += (int) r[1]; nReal++; }
            Random rnd = new Random(20261219L); double[] means = new double[200];
            for (int dIdx = 0; dIdx < 200; dIdx++) { double s = 0; int n = 0;
                for (int k = 0; k < sig.size(); k++) { long T = sig.get(k)[0]; List<String> el = new ArrayList<>(eligAt.getOrDefault(T, List.of())); el.remove(sigSym.get(k)); if (el.isEmpty()) continue;
                    String pick = el.get(rnd.nextInt(el.size())); double[] r = simTrade(bars.get(pick), T, VARS[(int) sig.get(k)[1]], slipAt.get(pick + "@" + T)); if (r == null) continue; s += r[0]; n++; }
                means[dIdx] = n > 0 ? s / n : Double.NaN; }
            double realMean = nReal > 0 ? realSum / nReal : Double.NaN; int below = 0, valid = 0; double mm = 0;
            for (double m : means) if (!Double.isNaN(m)) { valid++; mm += m; if (m < realMean) below++; }
            out.add(String.format(Locale.ROOT, "Signals this week: %d; same-rule simulation of those trades: mean net %+.2f%% per trade (%d still open, marked at the last close)", nReal, realMean * 100, realOpen));
            out.add(String.format(Locale.ROOT, "Random eligible coin at the same hour, same exits (200 draws, seed 20261219): mean of draws %+.2f%%; real result beats %.0f%% of draws", valid > 0 ? mm / valid * 100 : Double.NaN, valid > 0 ? 100.0 * below / valid : Double.NaN));
        }
        out.add("Universe now: " + base.size() + " pairs; errors: " + (ERR.isEmpty() ? "none" : String.join(" | ", ERR.subList(0, Math.min(5, ERR.size())))));
        Files.writeString(dir.resolve("baseline.txt"), String.join("\n", out) + "\n"); System.out.println(String.join("\n", out));
    }

    public static void main(String[] a) throws Exception {
        if (a.length >= 3 && a[0].equals("scan")) scan(Path.of(a[1]), Path.of(a[2]), a.length > 3 ? a[3] : null);
        else if (a.length >= 3 && a[0].equals("baseline")) baseline(Path.of(a[1]), a[2]);
        else if (a.length >= 2 && a[0].equals("venues")) { // connectivity test of the second-venue check: java LiveScanner.java venues BTC ETH ...
            long T = Math.floorDiv((long) d(M(J.parse(get(API + "time"))).get("serverTime")), H) * H - H;
            for (int i = 1; i < a.length; i++) { Bars b = fetch(a[i] + "USDT", T, 30); System.out.println(a[i] + ": " + venueCheck(a[i], T, b.c[b.n - 1], 0.20)); } }
        else System.err.println("usage: java LiveScanner.java scan <stateDir> <outDir> [asOfBarOpen] | baseline <journalDir> <mondayDate> | venues <BASE>...");
    }
}
