# Reflection
Although this was not my experience working with AWS, this was my first time using AWS as a tool to
work with my data pipeline, other than being a data store. Learning to use distributed data processing
via Glue was intriguing as my previous experiences with automating pipelines had all been locally performed
using Airflow. Overall, I enjoyed my time learning about AWS Glue and the benefits distributed computing
brings for Big Data Analytics. 

# Starter Data for the STEDI Human Balance Analysis project

# Overview

The following are the complete step-by-step tasks I did to update the data from its previous version:

1. Download customer, accelerometer, and step trainer data from the zip file.
2. Fix the formatting error and incomplete files. We call this the complete & cleaned data.
3. Upload the complete & cleaned data to AWS Glue.
4. Reduce the number of data points but do it smartly. Keep only relevant data.
5. Redo the project with the new data.
6. Record issues met and their solutions.

The files in this repository are the files I needed to submit to Udacity for the project. The .png files are screenshots of AWS Athena queries and can be disregarded.
The .sql files create the tables needed to perform the AWS Glue jobs outlined in the .py files. The .py files, of course, being the AWS Glue scripts used to execute the data
pipeline within AWS, 

# Highlights

Original data:

* 999 rows in the customer_landing table
* 744,413 rows in the accelerometer_landing table
* 239,760 rows in the step_trainer_landing table.
* When combined, there were 2+ million rows.
* Processing the accelerometer data alone took 36+ minutes. There's no hope to process the step trainer data. Most students (all?) submitted untested projects.
* There are customers with identical email addresses as mentioned in [this Knowledge question](https://knowledge.udacity.com/questions/999505).

Complete & Cleaned data:

* 758715 rows in the customer landing table
* Incomplete files:
    * customers/customers-1655295864820.json
    * customers/customers-1655296388814.json
    * customers/customers-1655293823654.json
    * customers/customers-1655293823654.json
    * accelerometer/accelerometer-1655471583651.json
    * step_trainer/step_trainer-1655471583651.json

Final/Reduced data:

* 956 customers, each with a unique email.
    * 474 customers with empty sharewithresearchasofdate.
* All of these customers have accelerometer and step trainer data.
    * Join with accelerometer data on emails.
    * Join with step trainer data on serial numbers and timestamps.
* 81,273 accelerometer rows, no duplicates.
* 28,680 step trainer rows, no duplicates.
* 81,273 combined rows.
* The entire data loading took only a bit less than 13 minutes - See the details in the Jobs section below.
* I ran into a myriad of issues when working on this project, due to course content problems. In the Issues and Tips sections below I detailed them and recorded my solutions.

# Queries
## All connected rows and sanitized

```
SELECT COUNT(*)

FROM "customer_cleaned_landing" cl

    JOIN "accelerometer_cleaned_landing" al ON cl.email = al.user

    JOIN "step_trainer_cleaned_landing" sl ON cl.serialnumber = sl.serialnumber AND al.timestamp = sl.sensorreadingtime

WHERE cl.sharewithresearchasofdate IS NOT NULL;
```

- There are currently 2,043,198 rows.
- Run time in Athena: 15.173 sec
- Data scanned 316.20 MB

## How many distinct emails are there?

```
SELECT COUNT(DISTINCT email) FROM "customer_cleaned_landing";
```

There are only 957 distinct emails.


## Are there duplicates in step trainer data (duplicated `sensorreadingtime` and `serialnumber` pairs, that is)?

```
SELECT sensorreadingtime, serialnumber, COUNT(*)
FROM step_trainer_cleaned_landing
GROUP BY sensorreadingtime, serialnumber
HAVING COUNT(*) > 1;
```

## Reduced data rows

* Get unique customers by emails with the earliest registrationDate.
* Get relevant accelerometer and step trainer data of those customers.

```
WITH
    cl_distinct_emails AS (
        SELECT *, row_number() OVER (PARTITION BY email ORDER BY email, registrationDate DESC) AS row_num
        FROM customer_cleaned_landing

    )
SELECT DISTINCT *
FROM cl_distinct_emails cl
    JOIN accelerometer_cleaned_landing al
        ON cl.email = al.user AND cl.row_num = 1
    JOIN step_trainer_cleaned_landing sl
        ON cl.serialnumber = sl.serialnumber
            AND al.timestamp = sl.sensorreadingtime;
```
