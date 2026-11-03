WITH ventas AS (

    SELECT
        id_venta,
        producto,
        precio

    FROM {{ source('raw', 'ventas') }}

)

SELECT
    id_venta,
    UPPER(TRIM(producto)) AS producto,
    CAST(precio AS NUMERIC) AS precio

FROM ventas