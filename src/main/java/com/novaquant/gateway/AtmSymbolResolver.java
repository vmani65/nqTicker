package com.novaquant.gateway;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * Loads NIFTY option master data from AccelPix and resolves the ATM weekly symbols.
 *
 * Format confirmed from AccelPix master data:
 *   Weekly  (non-last expiry) : NIFTY{YY}{M}{DD}{STRIKE}{CE|PE}  e.g. NIFTY2641323550CE
 *   Monthly (last expiry)     : NIFTY{YY}{MMM}{STRIKE}{CE|PE}    e.g. NIFTY26APR23550CE
 *
 * NIFTY weekly options expire on Tuesday; if Tuesday is a holiday the expiry
 * moves to the previous trading day (typically Monday).
 * Strike interval is 50 points.
 */
public class AtmSymbolResolver {

    private static final Logger log = LoggerFactory.getLogger(AtmSymbolResolver.class);

    private static final int    STRIKE_INTERVAL = 50;
    private static final ZoneId IST             = ZoneId.of("Asia/Kolkata");
    private static final DateTimeFormatter EXP_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** expiry epoch-ms → strike → [CE-symbol, PE-symbol] */
    private final NavigableMap<Long, Map<Integer, String[]>> index = new TreeMap<>();

    public AtmSymbolResolver(OkHttpClient httpClient) throws IOException {
        String encoded = URLEncoder.encode(AccelPixConfig.API_KEY, StandardCharsets.UTF_8);
        String url     = AccelPixConfig.API_BASE_URL
                + "/api/hsd/Masters/2?fmt=json&api_token=" + encoded;

        log.info("Fetching NIFTY option master data...");
        Request req = new Request.Builder().url(url).get().build();

        try (Response resp = httpClient.newCall(req).execute()) {
            if (!resp.isSuccessful())
                throw new IOException("Master data HTTP " + resp.code());

            JsonNode root = new ObjectMapper().readTree(resp.body().byteStream());
            int loaded = 0;

            for (JsonNode n : root) {
                if (!"NIFTY".equals(n.path("utkr").asText()))   continue;
                if (!"OPTIDX".equals(n.path("inst").asText()))  continue;

                String tkr = n.path("tkr").asText();
                boolean isCe = tkr.endsWith("CE");
                boolean isPe = tkr.endsWith("PE");
                if (!isCe && !isPe) continue;

                int    strike = (int) n.path("sp").asDouble();
                long   expMs  = LocalDateTime
                        .parse(n.path("exp").asText(), EXP_FMT)
                        .atZone(IST).toInstant().toEpochMilli();

                String[] pair = index
                        .computeIfAbsent(expMs, k -> new HashMap<>())
                        .computeIfAbsent(strike, k -> new String[2]);

                if (isCe) pair[0] = tkr; else pair[1] = tkr;
                loaded++;
            }
            log.info("Loaded {} NIFTY option records across {} expiries.", loaded, index.size());
        }
    }

    /**
     * Returns [CE-symbol, PE-symbol] for the ATM strike nearest to {@code ltp}
     * at the next available expiry. Returns null if master data is stale or missing.
     */
    public String[] resolveAtm(double ltp) {
        int    atm = atmStrike(ltp);
        long   now = System.currentTimeMillis();

        Map.Entry<Long, Map<Integer, String[]>> entry = index.ceilingEntry(now);
        if (entry == null) {
            log.warn("No upcoming NIFTY expiry found — master data may need refresh.");
            return null;
        }

        String[] pair = entry.getValue().get(atm);
        if (pair == null) {
            log.warn("Strike {} not found in expiry {}.", atm, new Date(entry.getKey()));
            return null;
        }
        return pair;
    }

    /** Rounds ltp to the nearest NIFTY strike (50-point intervals). */
    public static int atmStrike(double ltp) {
        return (int) Math.round(ltp / STRIKE_INTERVAL) * STRIKE_INTERVAL;
    }
}
