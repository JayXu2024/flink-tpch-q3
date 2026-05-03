package edu.hkust.bdt.q3.model;

import java.io.Serializable;

public class Lineitem implements Serializable {
  public boolean isInsert;
  public long orderKey;
  public double revenueContribution; // l_extendedprice * (1 - l_discount)
  public long shipDateEpochDay;

  public Lineitem() {}

  public Lineitem(boolean isInsert, long orderKey, double revenueContribution, long shipDateEpochDay) {
    this.isInsert = isInsert;
    this.orderKey = orderKey;
    this.revenueContribution = revenueContribution;
    this.shipDateEpochDay = shipDateEpochDay;
  }

  @Override
  public String toString() {
    return "Lineitem{"
        + "isInsert="
        + isInsert
        + ", orderKey="
        + orderKey
        + ", revenueContribution="
        + revenueContribution
        + ", shipDateEpochDay="
        + shipDateEpochDay
        + '}';
  }
}

