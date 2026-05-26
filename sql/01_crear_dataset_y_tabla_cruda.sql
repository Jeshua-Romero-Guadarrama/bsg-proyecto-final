/*
Crea el dataset y la tabla cruda que recibirá la carga inicial desde Google
Cloud Storage. La tabla mantiene los tipos originales del CSV de e-commerce
sin transformaciones, para conservar la trazabilidad de los datos.
*/


CREATE SCHEMA IF NOT EXISTS `bsg-proyecto-final-jrg-2026.bsg_ecommerce`
OPTIONS (
    location = "us-central1",
    description = "Almacén analítico del proyecto BSG, predicción de cancelaciones de e-commerce."
);


CREATE OR REPLACE TABLE `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_crudas` (
    invoice_no STRING OPTIONS (description = "Identificador de la factura, comienza con C cuando la venta fue cancelada."),
    stock_code STRING OPTIONS (description = "Código interno del producto."),
    descripcion STRING OPTIONS (description = "Descripción del producto."),
    cantidad INT64 OPTIONS (description = "Unidades vendidas en la línea de factura."),
    fecha_factura STRING OPTIONS (description = "Fecha y hora de la factura en formato original M/D/AAAA H:MM."),
    precio_unitario FLOAT64 OPTIONS (description = "Precio unitario en libras esterlinas."),
    cliente_id INT64 OPTIONS (description = "Identificador del cliente, puede ser nulo en compras anónimas."),
    pais STRING OPTIONS (description = "País del cliente.")
)
OPTIONS (
    description = "Tabla cruda que reproduce el CSV histórico ingresado al data lake."
);
