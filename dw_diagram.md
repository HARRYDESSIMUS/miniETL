startuml
--
customer_name : TEXT
city : TEXT
state : TEXT
country : TEXT
}


entity DIM_PRODUCT {
* product_id : TEXT
--
product_name : TEXT
category : TEXT
brand : TEXT
unit_price : DECIMAL
}


entity DIM_SELLER {
* seller_id : TEXT
}


entity DIM_DATE {
* date_id : INT
--
day : INT
month : INT
year : INT
quarter : INT
}


entity FACT_SALES {
* sale_id : SERIAL
--
order_id : TEXT
date_id : INT
customer_id : TEXT
product_id : TEXT
seller_id : TEXT
quantity : INT
unit_price : DECIMAL
discount : DECIMAL
tax : DECIMAL
shipping_cost : DECIMAL
total_amount : DECIMAL
payment_method : TEXT
order_status : TEXT
}


DIM_DATE ||..o{ FACT_SALES : "date_id ->"
DIM_CUSTOMER ||..o{ FACT_SALES : "customer_id ->"
DIM_PRODUCT ||..o{ FACT_SALES : "product_id ->"
DIM_SELLER ||..o{ FACT_SALES : "seller_id ->"


note bottom
Schéma en étoile (star schema):
- Dimensions : customer, product, seller, date
- Fact : sales
end note


@enduml