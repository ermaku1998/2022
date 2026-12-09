/* cap input rows for the captured run */
options obs=100;

libname IA ".";
data IA.IA_PMIX_SALES_HISTORY;
  input product_id pbo_location_id channel_cd $ gross_sales_amt sales_qty sales_dt :datetime20.;
  format sales_dt datetime20.;
datalines;
1 10 ALL 200 2 01JAN2020:00:00:00
1 10 ALL 0 0 02JAN2020:00:00:00
1 10 WEB 50 1 02JAN2020:00:00:00
2 10 ALL 90 3 03JAN2020:00:00:00
2 11 ALL 120 4 03JAN2020:00:00:00
3 11 ALL 10 1 05JAN2017:00:00:00
;
run;
data IA.IA_ASSORT_MATRIX_HISTORY;
  input product_id pbo_location_id start_dt :datetime20. end_dt :datetime20.;
  format start_dt end_dt datetime20.;
datalines;
1 10 01JAN2020:00:00:00 03JAN2020:00:00:00
2 10 02JAN2020:00:00:00 03JAN2020:00:00:00
2 11 03JAN2020:00:00:00 03JAN2020:00:00:00
;
run;
data IA.IA_PRICE_HISTORY;
  input product_id pbo_location_id gross_price_amt start_dt :datetime20. end_dt :datetime20.;
  format start_dt end_dt datetime20.;
datalines;
1 10 100 01JAN2020:00:00:00 02JAN2020:00:00:00
2 10 30 01JAN2020:00:00:00 03JAN2020:00:00:00
2 11 31 03JAN2020:00:00:00 02JAN2020:00:00:00
;
run;
