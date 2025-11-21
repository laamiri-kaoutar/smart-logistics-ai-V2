CREATE TABLE IF NOT EXISTS predictions (
    prediction DOUBLE PRECISION,
    "Days for shipment (scheduled)" INTEGER,
    "Order Region" VARCHAR,
    "Sales" DOUBLE PRECISION,
    "Order Item Quantity" INTEGER,
    "Order Item Profit Ratio" DOUBLE PRECISION,
    "Order City" VARCHAR,
    "Latitude" DOUBLE PRECISION,
    "Longitude" DOUBLE PRECISION,
    "Customer Segment" VARCHAR,
    "Category Name" VARCHAR,
    "Sales per customer" DOUBLE PRECISION,
    event_time VARCHAR
);