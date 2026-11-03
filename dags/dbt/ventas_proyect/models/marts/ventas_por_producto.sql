SELECT
    producto,

    COUNT(*) AS cantidad_ventas,

    SUM(precio) AS total_ventas,

    AVG(precio) AS ticket_promedio

FROM {{ ref('stg_ventas') }}

GROUP BY producto