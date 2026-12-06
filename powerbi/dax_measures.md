# Power BI DAX Measures for `VW_BOOKINGS`

Connect Power BI Desktop to Snowflake (`SAHULAT_DB.PUBLIC.VW_BOOKINGS`) and link a `DimDate` table to `VW_BOOKINGS[booking_date]`.

## 1. Total Bookings
*Business Question: How is overall booking volume trending across Karachi?*
```dax
Total Bookings = COUNTROWS('VW_BOOKINGS')
```

## 2. Realized Revenue (PKR)
*Business Question: Which areas and services generate the most completed revenue?*
```dax
Realized Revenue (PKR) =
CALCULATE(
    SUM('VW_BOOKINGS'[quoted_price_pkr]),
    'VW_BOOKINGS'[status] = "Completed"
)
```

## 3. Cancellation & No-Show Rate (%)
*Business Question: Which areas or channels suffer the highest booking drop-offs?*
```dax
Lost Booking Rate % =
DIVIDE(
    CALCULATE(
        COUNTROWS('VW_BOOKINGS'),
        'VW_BOOKINGS'[status] IN {"Cancelled", "No-show"}
    ),
    [Total Bookings],
    0
)
```

## 4. AI Assistant Booking Share (%)
*Business Question: What share of customers are booking via the Sahulat AI Assistant vs. App/Web?*
```dax
AI Assistant Share % =
DIVIDE(
    CALCULATE(
        COUNTROWS('VW_BOOKINGS'),
        'VW_BOOKINGS'[channel] = "AI Assistant"
    ),
    [Total Bookings],
    0
)
```
