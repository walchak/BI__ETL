-- SQLBook: Code


select *,
upper(firstname) as firstname_uppercase,
concat( firstname, " ", lastname) as full_name
from  bronze.customers