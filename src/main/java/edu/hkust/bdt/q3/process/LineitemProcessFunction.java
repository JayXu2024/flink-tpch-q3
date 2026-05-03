package edu.hkust.bdt.q3.process;

import edu.hkust.bdt.q3.model.Lineitem;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.time.LocalDate;

/**
 * Lineitem branch for TPC-H Q3:
 *
 * <pre>
 * AND l_shipdate &gt; date '1995-03-13'
 * </pre>
 *
 * Input is lineitem raw lines like:
 * +LI1|15519|785|1|17|24386.67|0.04|0.02|N|O|1996-03-13|...
 */
public class LineitemProcessFunction extends ProcessFunction<String, Lineitem> {

  // After the first header column (+LIxxx), the remaining tokens are:
  // 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 l_linenumber, 4 l_quantity,
  // 5 l_extendedprice, 6 l_discount, 7 l_tax, 8 l_returnflag, 9 l_linestatus,
  // 10 l_shipdate, ...
  private static final int IDX_L_ORDERKEY = 0;
  private static final int IDX_L_EXTENDEDPRICE = 5;
  private static final int IDX_L_DISCOUNT = 6;
  private static final int IDX_L_SHIPDATE = 10;

  private static final long SHIPDATE_AFTER_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();

  @Override
  public void processElement(String line, Context ctx, Collector<Lineitem> out) {
    if (line == null) {
      return;
    }
    String s = line.trim();
    if (s.isEmpty() || s.length() < 4) {
      return;
    }

    char sign = s.charAt(0);
    boolean isInsert;
    if (sign == '+') {
      isInsert = true;
    } else if (sign == '-') {
      isInsert = false;
    } else {
      return;
    }

    int bar = s.indexOf('|');
    if (bar < 0) {
      return;
    }

    String header = s.substring(1, bar); // LI123...
    if (!header.startsWith("LI") || header.length() < 3) {
      return;
    }

    String rest = s.substring(bar + 1);
    String[] tokens = rest.split("\\|", -1);
    if (tokens.length > 0 && tokens[tokens.length - 1].isEmpty()) {
      String[] trimmed = new String[tokens.length - 1];
      System.arraycopy(tokens, 0, trimmed, 0, trimmed.length);
      tokens = trimmed;
    }

    if (tokens.length <= IDX_L_SHIPDATE) {
      return;
    }

    long orderKey;
    double extendedPrice;
    double discount;
    long shipDateEpochDay;
    try {
      orderKey = Long.parseLong(tokens[IDX_L_ORDERKEY]);
      extendedPrice = Double.parseDouble(tokens[IDX_L_EXTENDEDPRICE]);
      discount = Double.parseDouble(tokens[IDX_L_DISCOUNT]);
      shipDateEpochDay = LocalDate.parse(tokens[IDX_L_SHIPDATE]).toEpochDay();
    } catch (Exception ex) {
      return;
    }

    if (!(shipDateEpochDay > SHIPDATE_AFTER_EPOCH_DAY)) {
      return;
    }

    double revenueContribution = extendedPrice * (1.0d - discount);
    out.collect(new Lineitem(isInsert, orderKey, revenueContribution, shipDateEpochDay));
  }
}

