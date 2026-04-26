package path.to._40c.nqTicker.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * AccelPix /quote response DTO.
 * Used ONLY inside the gateway thread for JSON deserialization — never on hot path.
 *
 * AccelPix field mapping:
 *   tkr = symbol, ltp = last price, op = open, hp = high, lp = low,
 *   cp = previous close, vol = volume, oi = open interest, bid/ask = best bid/ask
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class QuoteResponse {

    @JsonProperty("tkr") public String symbol;
    @JsonProperty("pr")  public double ltp;    // last traded price
    @JsonProperty("op")  public double open;
    @JsonProperty("hp")  public double high;
    @JsonProperty("lp")  public double low;
    @JsonProperty("cp")  public double close;  // previous close
    @JsonProperty("vol") public long   volume;
    @JsonProperty("oi")  public long   oi;
    @JsonProperty("bp")  public double bid;    // best bid price
    @JsonProperty("ap")  public double ask;    // best ask price
}
