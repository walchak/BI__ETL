-- SQLBook: Code
{{ config(materialized='view') }}

select *,
    case
         when status = '01' then "En cours"
         when status = '02' then "Terminée"
         when status = '03' then "Annulée"
    end as StatusDescription
from  bronze.orders
