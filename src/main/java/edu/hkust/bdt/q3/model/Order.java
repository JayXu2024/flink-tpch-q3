package edu.hkust.bdt.q3.model;

import java.io.Serializable;

public class Order implements Serializable {
  public boolean isInsert;
  public long orderKey;
  public long custKey;
  public long orderDateEpochDay; // yyyy-mm-dd -> epochDay
  public int shipPriority;

  public Order() {}

  public Order(boolean isInsert, long orderKey, long custKey, long orderDateEpochDay, int shipPriority) {
    this.isInsert = isInsert;
    this.orderKey = orderKey;
    this.custKey = custKey;
    this.orderDateEpochDay = orderDateEpochDay;
    this.shipPriority = shipPriority;
  }

  @Override
  public String toString() {
    return "Order{"
        + "isInsert="
        + isInsert
        + ", orderKey="
        + orderKey
        + ", custKey="
        + custKey
        + ", orderDateEpochDay="
        + orderDateEpochDay
        + ", shipPriority="
        + shipPriority
        + '}';
  }
}

