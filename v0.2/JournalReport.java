import java.nio.file.*;
import java.time.*;
import java.util.*;

/**
 * OpenCrypto Lab - JournalReport v0.1-EXP: deterministic daily / weekly metrics from the journal CSVs (no network, no judgement).
 * UNVALIDATED EXPERIMENTAL STRATEGIES A, B, C (paper only).
 *   java JournalReport.java daily  <dir> <YYYY-MM-DD> [activationUtc]     -> prints the report, writes <dir>/performance-rows.csv
 *   java JournalReport.java weekly <dir> <monday YYYY-MM-DD> [activationUtc] -> week + since-start report and a check against the daily rows
 * <dir> may hold: closed-trades.csv, open-positions.csv, portfolio-state.csv, scans.csv (scan rows covering the period),
 * notifications.csv, daily-performance.csv (weekly check). Missing files count as empty.
 * Hourly status pushes are counted from the notified_utc column of the scan rows (since 2026-12-20); other pushes from notifications.csv.
 * A run counts for the hour in which its data bar closed (market_data_utc), so a manual run that started just before the hour still counts once.
 */
public class JournalReport {
    static final long H = 3_600_000L;
    static final String[] VARS = {"v0.1-EXP/A", "v0.1-EXP/B", "v0.1-EXP/C"};
    static final String OUT_H = "date_utc,strategy_version,scope,signals,trades_closed,wins,losses,win_rate_pct,avg_win_pct,avg_loss_pct,gross_pct,net_pct,net_after_tax_pct,profit_factor,expectancy_pct,avg_hours_to_target,avg_mfe_pct,avg_mae_pct,false_positive_pct,pnl_usd,equity_usd,max_drawdown_pct,paused,runs_expected,runs_completed,light_runs,full_runs,avg_start_delay_min,notifications_sent,data_failures";

    static List<Map<String, String>> csv(Path p) throws Exception {
        List<Map<String, String>> out = new ArrayList<>(); if (!Files.exists(p)) return out;
        List<String> ls = Files.readAllLines(p); if (ls.isEmpty()) return out; String[] hd = ls.get(0).split(",", -1);
        for (String l : ls.subList(1, ls.size())) { if (l.isBlank() || l.equals(ls.get(0))) continue; String[] v = l.split(",", -1); Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < hd.length; i++) m.put(hd[i], i < v.length ? v[i] : ""); out.add(m); }
        return out;
    }
    static long t(String s) { try { s = s == null ? "" : s.trim(); if (s.matches(".*T\\d\\d:\\d\\dZ")) s = s.replace("Z", ":00Z"); return Instant.parse(s).toEpochMilli(); } catch (Exception e) { return Long.MIN_VALUE; } }
    static double n(Map<String, String> m, String k) { try { String v = m.get(k); return v == null || v.isBlank() ? Double.NaN : Double.parseDouble(v); } catch (Exception e) { return Double.NaN; } }
    static String f(double x) { return Double.isNaN(x) || Double.isInfinite(x) ? "" : String.format(Locale.ROOT, "%.2f", x); }
    static boolean in(long x, long a, long b) { return x != Long.MIN_VALUE && x >= a && x < b; }
    static double mean(List<Double> v) { return v.isEmpty() ? Double.NaN : v.stream().mapToDouble(Double::doubleValue).average().orElse(Double.NaN); }

    record Rel(int expected, int done, int light, int full, double delay, int dataFail, int notifs, List<String> missed, int hourlyPushes) {}
    static Rel reliability(List<Map<String, String>> scans, List<Map<String, String>> notes, long P0, long P1, long act) {
        long now = System.currentTimeMillis(), from = Math.max(P0, act == Long.MIN_VALUE ? P0 : Math.floorDiv(act + H - 1, H) * H);
        TreeSet<Long> exp = new TreeSet<>(), done = new TreeSet<>();
        for (long h = from; h < Math.min(P1, now - 10 * 60_000L); h += H) exp.add(h);
        int light = 0, full = 0, fail = 0, hp = 0; List<Double> delays = new ArrayList<>(); Set<String> ids = new HashSet<>();
        for (Map<String, String> r : scans) { long rs = t(r.get("run_started_utc")); if (!in(rs, P0, P1) || !ids.add(r.get("scan_id"))) continue;
            long md = t(r.get("market_data_utc")), hr = Math.floorDiv(md != Long.MIN_VALUE ? md : rs, H) * H; // run hour = close of the bar the run used
            done.add(hr);
            if ("1".equals(r.get("assets_examined")) || r.getOrDefault("data_sources", "").contains("survey")) light++; else full++; // light = no trading scan
            String nt = r.getOrDefault("notified_utc", ""); if (!nt.isBlank() && !nt.equals("PENDING")) hp++; // hourly status push sent
            long sc = t(r.get("scheduled_for_utc")); if (sc != Long.MIN_VALUE && Math.floorDiv(sc, H) * H == hr) delays.add((rs - sc) / 60000.0); // a manual run that crossed the hour is not a late run
            String d = r.getOrDefault("decisions_summary", ""); if (d.startsWith("DATA UNAVAILABLE") || !r.getOrDefault("errors", "").isBlank()) fail++; }
        List<String> missed = new ArrayList<>(); for (long h : exp) if (!done.contains(h)) missed.add(Instant.ofEpochMilli(h).toString().substring(0, 13) + "h");
        int nn = hp; for (Map<String, String> r : notes) if (in(t(r.get("sent_utc")), P0, P1)) nn++;
        return new Rel(exp.size(), (int) exp.stream().filter(done::contains).count(), light, full, mean(delays), fail, nn, missed, hp);
    }

    /** one row of metrics for a rule and scope ("all" = every signal incl. signal-only trades; "funded" = paper portfolio trades) */
    static String[] metrics(String ver, String scope, List<Map<String, String>> closed, List<Map<String, String>> open, Map<String, String> st, long P0, long P1, boolean periodSignals) {
        List<Map<String, String>> c = new ArrayList<>(); int signals = 0;
        for (Map<String, String> r : closed) if (ver.equals(r.get("strategy_version")) && (scope.equals("all") || "1".equals(r.get("funded")))) {
            if (in(t(r.get("exit_utc")), P0, P1)) c.add(r); if (!periodSignals || in(t(r.get("entry_utc")), P0, P1)) signals++; }
        for (Map<String, String> r : open) if (ver.equals(r.get("strategy_version")) && (scope.equals("all") || "1".equals(r.get("funded"))) && (!periodSignals || in(t(r.get("entry_utc")), P0, P1))) signals++;
        List<Double> win = new ArrayList<>(), loss = new ArrayList<>(), net = new ArrayList<>(), hT = new ArrayList<>(), mfe = new ArrayList<>(), mae = new ArrayList<>();
        double gross = 0, after = 0, pnl = 0; int stops = 0;
        for (Map<String, String> r : c) { double x = n(r, "net_pct"); net.add(x); (x > 0 ? win : loss).add(x); gross += n(r, "gross_pct"); after += n(r, "net_after_india_tax_pct");
            if (!Double.isNaN(n(r, "pnl_usd"))) pnl += n(r, "pnl_usd"); if ("TARGET".equals(r.get("exit_reason"))) hT.add(n(r, "holding_hours")); if ("STOP".equals(r.get("exit_reason"))) stops++;
            mfe.add(n(r, "mfe_pct")); mae.add(n(r, "mae_pct")); }
        double sw = win.stream().mapToDouble(Double::doubleValue).sum(), sl = loss.stream().mapToDouble(Double::doubleValue).sum(), sn = sw + sl;
        boolean fu = scope.equals("funded");
        return new String[]{ver, scope, String.valueOf(signals), String.valueOf(c.size()), String.valueOf(win.size()), String.valueOf(loss.size()),
                f(c.isEmpty() ? Double.NaN : 100.0 * win.size() / c.size()), f(mean(win)), f(mean(loss)), c.isEmpty() ? "" : f(gross), c.isEmpty() ? "" : f(sn), c.isEmpty() ? "" : f(after),
                f(sl < 0 ? sw / -sl : Double.NaN), f(mean(net)), f(mean(hT)), f(mean(mfe)), f(mean(mae)), f(c.isEmpty() ? Double.NaN : 100.0 * stops / c.size()),
                fu ? f(pnl) : "", fu && st != null ? st.getOrDefault("equity_usd", "") : "", fu && st != null ? st.getOrDefault("max_drawdown_pct", "") : "", st != null ? st.getOrDefault("paused", "") : ""};
    }

    static String missedText(List<String> m) { if (m.isEmpty()) return "none"; if (m.size() <= 6) return m.toString();
        return m.size() + " hours (" + String.join(", ", m.subList(0, 3)) + " ... " + String.join(", ", m.subList(m.size() - 3, m.size())) + ")"; }

    public static void main(String[] a) throws Exception {
        if (a.length < 3) { System.err.println("usage: java JournalReport.java daily|weekly <dir> <date> [activationUtc]"); System.exit(1); }
        boolean weekly = a[0].equals("weekly"); Path dir = Path.of(a[1]); LocalDate d0 = LocalDate.parse(a[2]);
        long P0 = d0.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli(), P1 = P0 + (weekly ? 168 : 24) * H, act = a.length > 3 ? t(a[3]) : Long.MIN_VALUE;
        List<Map<String, String>> closed = csv(dir.resolve("closed-trades.csv")), open = csv(dir.resolve("open-positions.csv")), scans = csv(dir.resolve("scans.csv")),
                notes = csv(dir.resolve("notifications.csv")), daily = csv(dir.resolve("daily-performance.csv"));
        Map<String, Map<String, String>> st = new HashMap<>(); for (Map<String, String> r : csv(dir.resolve("portfolio-state.csv"))) st.put(r.get("strategy_version"), r);
        Rel rel = reliability(scans, notes, P0, P1, act);
        String label = weekly ? "week-" + d0 : d0.toString();
        StringBuilder txt = new StringBuilder(String.format(Locale.ROOT, "%s %s (UTC) - v0.1-EXP UNVALIDATED EXPERIMENT, paper only%n", weekly ? "Week from" : "Day", d0));
        txt.append(String.format(Locale.ROOT, "Runs: expected %d, completed %d (light %d, full %d), missed %s; avg start delay %s min; data failures %d; pushes %d (hourly status pushes %d of %d runs)%n",
                rel.expected(), rel.done(), rel.light(), rel.full(), missedText(rel.missed()), f(rel.delay()), rel.dataFail(), rel.notifs(), rel.hourlyPushes(), rel.light() + rel.full()));
        String[] hdr = OUT_H.split(","); List<String> rows = new ArrayList<>();
        for (String ver : VARS) for (String scope : new String[]{"all", "funded"}) {
            String[] m = metrics(ver, scope, closed, open, st.get(ver), P0, P1, true);
            StringJoiner j = new StringJoiner(","); j.add(label); for (String x : m) j.add(x);
            j.add(String.valueOf(rel.expected())).add(String.valueOf(rel.done())).add(String.valueOf(rel.light())).add(String.valueOf(rel.full()))
             .add(f(rel.delay())).add(String.valueOf(rel.notifs())).add(String.valueOf(rel.dataFail()));
            rows.add(j.toString());
            txt.append(String.format(Locale.ROOT, "%s %-6s signals %s, closed %s (wins %s, losses %s), win rate %s%%, avg win %s%%, avg loss %s%%, net sum %s%%, after-tax sum %s%%, PF %s, expectancy %s%%, hours to target %s, MFE %s%%, MAE %s%%, stopped %s%%%s%n",
                    ver.substring(ver.length() - 1), scope, m[2], m[3], m[4], m[5], m[6], m[7], m[8], m[10], m[11], m[12], m[13], m[14], m[15], m[16], m[17],
                    scope.equals("funded") ? String.format(Locale.ROOT, ", P&L $%s, equity $%s, max DD %s%%, paused %s", m[18], m[19], m[20], m[21]) : ""));
        }
        if (weekly) {
            txt.append("Since start (all closed trades provided):\n");
            for (String ver : VARS) for (String scope : new String[]{"all", "funded"}) { String[] m = metrics(ver, scope, closed, open, st.get(ver), Long.MIN_VALUE + 1, Long.MAX_VALUE, false);
                txt.append(String.format(Locale.ROOT, "  %s %-6s signals %s, closed %s, win rate %s%%, net sum %s%%, after-tax sum %s%%, expectancy %s%%, PF %s%n", ver.substring(ver.length() - 1), scope, m[2], m[3], m[6], m[10], m[11], m[13], m[12])); }
            txt.append("Check against daily rows:");
            boolean ok = true;
            for (String ver : VARS) for (String scope : new String[]{"all", "funded"}) {
                double dc = 0, dn = 0; for (Map<String, String> r : daily) { LocalDate dd; try { dd = LocalDate.parse(r.get("date_utc")); } catch (Exception e) { continue; }
                    long x = dd.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli(); if (!in(x, P0, P1) || !ver.equals(r.get("strategy_version")) || !scope.equals(r.get("scope"))) continue;
                    dc += Double.isNaN(n(r, "trades_closed")) ? 0 : n(r, "trades_closed"); dn += Double.isNaN(n(r, "net_pct")) ? 0 : n(r, "net_pct"); }
                String[] m = metrics(ver, scope, closed, open, st.get(ver), P0, P1, true); double wc = Double.parseDouble(m[3]), wn = m[10].isEmpty() ? 0 : Double.parseDouble(m[10]);
                if (Math.abs(dc - wc) > 0.5 || Math.abs(dn - wn) > 0.05) { ok = false; txt.append(String.format(Locale.ROOT, " MISMATCH %s %s: daily rows %d trades / %.2f%% vs week %d / %.2f%%;", ver, scope, (int) dc, dn, (int) wc, wn)); } }
            txt.append(ok ? " OK\n" : "\n");
        }
        if (!weekly) Files.writeString(dir.resolve("performance-rows.csv"), String.join("\n", rows) + "\n");
        System.out.print(txt);
    }
}
