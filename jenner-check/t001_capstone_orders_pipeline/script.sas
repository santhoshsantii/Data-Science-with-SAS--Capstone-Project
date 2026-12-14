/* SAS Capstone Project */
/* Importing the Datasets */
%let path =.;

/* orders.csv: a 36-row sample of the file, read with the same columns */
data orders;
	infile datalines dsd dlm=',';
	informat Order_Date Delivery_Date date9. Customer_Dob yymmdd10.;
	format Order_Date Delivery_Date date9. Customer_Dob yymmdd10.;
	length Product_Line $ 20 Product_Category $ 30 Customer_Country $ 2 Customer_Continent $ 20;
	input Order_ID Order_Date Delivery_Date Order_Type Product_ID Product_Line $ 
		Product_Category $ Quantity Retail_Price Cost_Price Customer_Country $ 
		Customer_Continent $ Customer_Dob;
datalines;
1244334691,31-Dec-18,01-Jan-19,2,2.401E+11,Sports,Assorted Sports Articles,2,29.2,12.4,fr,Europe,1999-12-15
1244333347,31-Dec-18,31-Dec-18,1,2.401E+11,Sports,Assorted Sports Articles,2,363,155.7,be,Europe,1966-06-14
1244333154,31-Dec-18,31-Dec-18,1,2.201E+11,Clothes & Shoes,Clothes,2,121.4,60.9,au,Australia/Pacific,1967-03-28
1244325186,30-Dec-18,31-Dec-18,2,2.20101E+11,Clothes & Shoes,Clothes,2,16.8,7.6,be,Europe,1971-04-14
1244335565,31-Dec-18,31-Dec-18,99,2.20101E+11,Clothes & Shoes,Clothes,2,23,7.5,IT,Europe,1975-08-04
1244335244,31-Dec-18,31-Dec-18,99,2.402E+11,Sports,Golf,2,122,59.9,GB,Europe,1980-07-09
1244333558,31-Dec-18,05-Jan-19,99,2.404E+11,Sports,Racket Sports,2,93,40.9,DE,Europe,1980-02-11
1244336156,31-Dec-18,31-Dec-18,1,2.405E+11,Sports,Running - Jogging,-1,117.8,52.2,IT,Europe,1995-04-23
1244319311,29-Dec-18,29-Dec-18,1,2.10201E+11,Children,Children Sports,-1,55.98,48.1,BE,Europe,1965-08-01
1242825854,17-Jul-18,22-Jul-18,2,2.20101E+11,Clothes & Shoes,Clothes,2,38.8,17.6,GB,Europe,1965-03-26
1243689274,21-Oct-18,21-Oct-18,1,2.406E+11,Sports,Swim Sports,1,30.4,9.2,BE,Europe,1981-08-13
1242487603,10-Jun-18,10-Jun-18,1,2.30101E+11,Outdoors,Outdoors,1,129.8,63.2,AU,Australia/Pacific,1979-04-16
1241082272,05-Jan-18,09-Jan-18,2,2.202E+11,Clothes & Shoes,Shoes,1,35.4,17.8,IT,Europe,1991-03-24
1244152895,10-Dec-18,10-Dec-18,1,2.407E+11,Sports,Team Sports,2,45.7,18.6,US,North America,1966-08-25
1244068481,01-Dec-18,01-Dec-18,1,2.202E+11,Clothes & Shoes,Shoes,2,315.6,158,FR,Europe,1973-12-20
1241780225,23-Mar-18,23-Mar-18,1,2.202E+11,Clothes & Shoes,Shoes,1,50.2,25.2,US,North America,1984-01-30
1243963262,19-Nov-18,23-Nov-18,1,2.407E+11,Sports,Team Sports,1,21.99,7.25,US,North America,1968-04-24
1242624972,25-Jun-18,25-Jun-18,1,2.10201E+11,Children,Children Sports,2,10.4,4.5,ES,Europe,2001-03-02
1241484166,19-Feb-18,19-Feb-18,1,2.401E+11,Sports,Assorted Sports Articles,1,34.6,14.4,GB,Europe,1989-09-30
1244119773,07-Dec-18,07-Dec-18,1,2.20101E+11,Clothes & Shoes,Clothes,2,94,42.9,AU,Australia/Pacific,1977-04-11
1241934259,10-Apr-18,10-Apr-18,1,2.20101E+11,Clothes & Shoes,Clothes,1,54.2,21.75,DE,Europe,1994-07-04
1243354531,13-Sep-18,13-Sep-18,1,2.402E+11,Sports,Golf,1,18.9,9.55,US,North America,2001-02-16
1244189817,14-Dec-18,14-Dec-18,1,2.10201E+11,Children,Children Sports,2,79.6,34.6,IT,Europe,1981-08-05
1243998864,23-Nov-18,23-Nov-18,1,2.10201E+11,Children,Children Sports,2,93.4,42.2,IT,Europe,2003-01-18
1242301725,20-May-18,20-May-18,1,2.407E+11,Sports,Team Sports,2,47,19,US,North America,1974-01-30
1242381221,29-May-18,29-May-18,1,2.202E+11,Clothes & Shoes,Shoes,1,112.6,51.3,FR,Europe,1983-11-12
1244076702,02-Dec-18,02-Dec-18,1,2.202E+11,Clothes & Shoes,Shoes,2,224.2,112.3,GB,Europe,1973-11-11
1243209316,29-Aug-18,01-Sep-18,3,2.201E+11,Clothes & Shoes,Clothes,5,370,184.75,BE,Europe,1994-07-08
1243978072,21-Nov-18,21-Nov-18,1,2.401E+11,Sports,Assorted Sports Articles,1,47.6,19.8,IT,Europe,1960-02-27
1241680822,13-Mar-18,13-Mar-18,1,2.405E+11,Sports,Running - Jogging,1,49.5,20.65,DE,Europe,1995-06-19
1242347122,25-May-18,25-May-18,1,2.20101E+11,Clothes & Shoes,Clothes,1,106.2,50.6,GB,Europe,1982-04-04
1244114622,06-Dec-18,08-Dec-18,2,2.201E+11,Clothes & Shoes,Clothes,2,23.2,11.7,GB,Europe,1979-08-05
1241590705,02-Mar-18,05-Mar-18,2,2.405E+11,Sports,Running - Jogging,1,26.2,8.85,US,North America,1971-12-23
1243825849,04-Nov-18,04-Nov-18,1,2.408E+11,Sports,Winter Sports,1,178.88,71.55,US,North America,1984-05-02
1243301899,07-Sep-18,07-Sep-18,1,2.202E+11,Clothes & Shoes,Shoes,2,241.4,133,US,North America,1995-04-24
1241200570,19-Jan-18,19-Jan-18,1,2.301E+11,Outdoors,Outdoors,2,191.8,96.1,AU,Australia/Pacific,1988-11-16
;
run;

proc print data=orders(obs=10);
run;

proc contents data=orders;
run;

/* country_lookup.xlsx (Countries sheet): rows for the countries in the sample */
libname cntry ".";

data cntry.countries;
	infile datalines dsd dlm=',';
	length Country_Key $ 2 Country_Name $ 40;
	input Country_Key $ Lat Lon Country_Name $;
datalines;
AG,17.0608,-61.7964,Antigua/Barbuda
AU,-25.2744,133.7751,Australia
BE,50.5039,4.4699,Belgium
CF,6.6111,20.9394,Central African Republic
DE,51.1657,10.4515,Germany
ES,40.4637,-3.7492,Spain
FR,46.2276,2.2137,France
GB,55.3781,-3.4360,Great Britain
IT,41.8719,12.5674,Italy
US,37.0902,-95.7129,United States of America
;
run;

proc print data=cntry.countries(obs=10);
run;

proc contents data=cntry.countries;
run;

/* Validating the data */
proc freq data=cntry.countries order=freq;
	tables country_key country_name;

proc print data=cntry.countries;
	where country_key in ('AG', 'CF', 'GB', 'US');
	var country_key country_name;

proc sort data=cntry.countries out=country_clean dupout=dups nodupkey;
	by country_key;

	/* Cleaning datasets */
	/* Orders Frequency Analysis:  */
/* Find out and put your analysis in excel sheet */
ods pdf file="&path/Anomalies.pdf";

proc print data=orders;
	title 'Orders with invalid date';
	where order_date > delivery_date;
run;

proc freq data=orders;
	title 'Invalid order type';
	table order_type;

proc freq data=orders;
	title 'Invalid case of the country key';
	table Customer_Country;
	ods pdf close;

proc freq data=orders;
	table Customer_Continent;

proc means data=orders;
	var quantity retail_price cost_price;

proc print data=orders;
	where quantity < 0;

/* Solving the Issues: */
/* Solving Delivery date issue */
data data orders_clean1;
	set orders;
	where delivery_date >=order_date;
run;

proc print data=orders_clean1;
	where order_date > delivery_date;

/* Solving Order Type Issue */
data orders_clean2(drop=order_type);
	set orders_clean1;
	length Order_type_det $10;

	select(order_type);
		when (1) Order_type_det='Retail';
		when (2) Order_type_det='Phone';
		when (3) Order_type_det='Internet';
		otherwise Order_type_det='Invalid';
	end;
run;

proc freq data=orders_clean2;
	table Order_type_det;

/*Solving Country key case issue */
data orders_clean3;
	set orders_clean2;
	Customer_Country=upcase(Customer_Country);
run;

proc freq data=orders_clean3;
	table customer_country;

data orders_clean4;
	set orders_clean3;

	if quantity < 0 then
		quantity=0;
run;

/* Creating Age Group */
proc format;
	value AgeGroup LOW-18='<=18' 19-25='BW 19 and 25' 26-40='BW 26 and 40' 
		41 - 60='BW 41-60' 61-HIGH='>=61' other='Unknown';

/* Creating Shipping Days, Profit, Age Group to Use it in problem later */
data orders_clean5(drop=age customer_dob retail_price cost_price quantity);
	set orders_clean4;
	profit=(retail_price - cost_price) * quantity;
	shipping_days=intck('day', Order_Date, Delivery_Date);
	age=intck('year', Customer_Dob, today());
	age_group=put(age, AgeGroup.);
run;

proc sort data=country_clean;
	by country_key;

proc sort data=orders_clean5;
	by customer_country;

/* Merging the datasets */
data final_clean(drop=lat lon);
	merge country_clean(in=in1 rename=(country_key=customer_country)) 
		orders_clean5(in=in2);
	by customer_country;

	if in1=1 and in2=1;
run;

/* Which months have the highest and lowest total number of orders? */
proc freq data=final_clean order=freq;
	table order_date/nocum;
	format order_date monname.;

/* How many orders are distributed by each continent? */
proc freq data=final_clean order=freq;
	table Customer_Continent/nocum;

/* Within each continent how many orders were placed via retail, internet or phone? */
proc freq data=final_clean order=freq;
	table Customer_Continent*Order_type_det/norow nocol nopercent;

	/* Ship Days Summary:  */
/* How Many days on average does it take for an order to be delivered? */
proc means data=final_clean mean maxdec=2;
	var shipping_days;
	where shipping_days > 0;

/* Are there any countries where shipment takes longer? */
proc means data=final_clean mean maxdec=2;
	var shipping_days;
	class country_name;
	where shipping_days > 0;

	/* Profit Analysis by Customer Age:  */
/* Which customer age group produces the highest median profit per order  */
proc means data=final_clean median maxdec=2 noprint nway;
	var profit;
	class age_group;
	output out=profit_summ median=medprof;