Step1.
First we should have the AWS account created or with IAM User you can login
=
<img width="1920" height="949" alt="Screenshot (11)" src="https://github.com/user-attachments/assets/dfe93707-7e5e-41b6-ab3d-b2fb8dc86903" />

Step 2: Create the Orders DynamoDB Table 
=
1. Sign in to AWS Console → Services → DynamoDB. 

2. Click Create Table. 

3. Enter table details: 


    o Table name: Orders

    o Primary key: 

    ▪ Partition key: OrderID (String) 

    ▪ Sort key: OrderDate (String) 

4. Under Capacity mode → select On-demand. 

5. Click Create Table.
<img width="1874" height="918" alt="Screenshot 2025-09-22 094144" src="https://github.com/user-attachments/assets/e8a04e69-7cb9-48eb-bc0b-8013c4115097" />
<img width="1876" height="921" alt="Screenshot 2025-09-22 094206" src="https://github.com/user-attachments/assets/19252c93-e284-4608-9cf8-05398f889392" />

Step 3: Insert Sample Data
=
• Your table has keys: OrderID (PK) and OrderDate (SK). 

• Use ISO-8601 format for dates (YYYY-MM-DDTHH:MM:SSZ). 

• Insert 15 sample orders (JSON format). 

{ 

} 

"OrderID": { "S": "O1001" }, 

"OrderDate": { "S": "2025-22-01T09:10:00Z" }, 

"Customer": { "S": "Alice" }, 

"Amount": { "N": "250" }, 

"Status": { "S": "Shipped" }

Step 4: Create Glue Crawlers 
=
4.1 Create Glue Database 
=
1. Go to AWS Glue → Databases. 

2. Click Add Database. 

3. Name: ordersdb. 

4. Click Create.
<img width="1900" height="821" alt="image" src="https://github.com/user-attachments/assets/01a316a1-c6e8-477d-b73b-2df632ca1d91" />
In Database create two table:

1.ordersetljob

2.shipped

<img width="1896" height="910" alt="image" src="https://github.com/user-attachments/assets/973e9015-8a62-4ab8-bc29-443fa942418e" />

4.2 Create IAM Roles (Two Variants ) 
=
Group 1 (Minimal Attached Policies Only) 

• Attached Policies: 

   o AmazonDynamoDBReadOnlyAccess 
  
   o AmazonS3ReadOnlyAccess 
   
   o AWSGlueServiceRole
   <img width="1902" height="855" alt="image" src="https://github.com/user-attachments/assets/7fae15eb-9f32-4396-ac77-4e2f1b8e026c" />

Group 2 (All Policies Inline + Attached) 
  =
  • Inline S3 Full Access Policy (example): 
  
  • Attached Policies: 
     
     o AmazonDynamoDBReadOnlyAccess 
    
     o AmazonS3FullAccess 
     
     o AWSGlueServiceRole 
    
     o DynamoDB read: DescribeTable, Scan, GetItem, Query for the Orders table 
         ARN.  
    
     o S3 access to your bucket: GetObject, PutObject, ListBucket for arn:aws:s3:::my
      orders analy cs01 
 
  • Trust Policy remains same but includes S3 explicitly if required. 
<img width="1867" height="852" alt="image" src="https://github.com/user-attachments/assets/23732cd2-19c3-473d-8dec-e03e1be3bc50" />

4.3 Create Crawlers 
=
Crawler 1: DynamoDB → Glue 

1. Go to Glue → Crawlers → Create Crawler. 

2. Name: OrdersDynamoCrawler. 

3. Data Source: DynamoDB → select Orders table. 

4. IAM Role: Choose G1 IAM Role. 

5. Target Database: ordersdb. 

6. Run on-demand.
<img width="1877" height="812" alt="image" src="https://github.com/user-attachments/assets/9581d8e0-981e-4edc-af21-cec3a8e92363" />
<img width="1907" height="848" alt="image" src="https://github.com/user-attachments/assets/b7837f8a-f2fb-45cc-a56f-e2c9f24e6c2c" />
<img width="1902" height="346" alt="image" src="https://github.com/user-attachments/assets/61ac1540-e3e2-4c56-ab59-5d686c089377" />

Crawler 2: S3 → Glue 
=
1. Go to Glue → Crawlers → Create Crawler. 

2. Name: OrdersS3Crawler. 

3. Data Source: S3 → bucket path: s3://my-orders-shipped/

4. IAM Role: Choose G2 IAM Role. 

5. Target Database: ordersdb. 

6. Run on-demand.
<img width="1870" height="919" alt="Screenshot 2025-09-22 102847" src="https://github.com/user-attachments/assets/b136da98-a552-46db-8722-27bca8020565" />

Step 5: Create AWS Glue ETL Job (Transformation) 
=
Glue ETL (Spark) will filter only shipped orders and write to S3 in Parquet format. 

1. Go to AWS Glue → Jobs → Add job 

   o Name: OrdersETLJob 

   o IAM Role: Use same role with DynamoDB + S3 access.(G2) 

   o Source: From Catalog → ordersdb.orders 

   o Target: S3 → my-orders-analytics (create bucket before).

   o Format: Parquet.

2. script: 

3. import sys  

4. import re  

5. from awsglue.transforms import *  

6. from awsglue.u ls import getResolvedOp ons  

7. from pyspark.context import SparkContext  

8. from awsglue.context import GlueContext  

9. from awsglue.job import Job  

10. from awsglue.dynamicframe import DynamicFrame  

11. import pyspark.sql.func ons as F  

12. # --- JOB ARGS ---  

13. args = getResolvedOp ons(sys.argv, ['JOB_NAME'])  

14. sc = SparkContext()  

15. glueContext = GlueContext(sc)  

16. spark = glueContext.spark_session  

17. job = Job(glueContext)  

18. job.init(args['JOB_NAME'], args)  

19. # --- CONFIG ---  

20. DATABASE = "ordersdb"  

21. TABLE_NAME = "orders"  

22. OUTPUT_PATH = "s3://my-orders-analy cs01/shipped/"  

23. # --- READ from Glue Data Catalog (DynamoDB table) ---  

24. datasource_dyf = glueContext.create_dynamic_frame.from_catalog(  

25. database=DATABASE,  

26. table_name=TABLE_NAME,  

27. transforma on_ctx="datasource_dyf"  

28. )  

29. # Convert to Spark DataFrame  

30. df = datasource_dyf.toDF()  

31. # --- FIX Amount column ---  

32. # DynamoDB "choice" type: struct with {double, long}  

33. df = df.withColumn(  

34. "Amount",  

35. F.when(F.col("Amount.double").isNotNull(), F.col("Amount.double"))  

36. .when(F.col("Amount.long").isNotNull(), F.col("Amount.long").cast("double"))  

37. .otherwise(F.lit(None))  

38. )  

39. # --- FILTER shipped orders (case-insensi ve) ---  

40. f  

41. iltered_df = df.filter(F.lower(F.col("Status")) == "shipped")  

42. # Convert back to DynamicFrame  

43. f  

44. iltered_dyf = DynamicFrame.fromDF(filtered_df, glueContext, "filtered_dyf")  

45. # --- WRITE to S3 ---  

46. glueContext.write_dynamic_frame.from_op ons(  

47. frame=filtered_dyf,  

48. connec on_type="s3",  

49. connec on_op ons={"path": OUTPUT_PATH, "par onKeys": []},  

50. format="parquet",  

51. format_op ons={"compression": "snappy"},  

52. transforma on_ctx="s3_sink"  

53. )  

54. job.commit()

55. }
<img width="1890" height="917" alt="image" src="https://github.com/user-attachments/assets/4b53c2b6-5fbd-48bc-a93b-99aee4d625eb" />
<img width="1892" height="870" alt="Screenshot 2025-09-22 105103" src="https://github.com/user-attachments/assets/6230e582-51b6-4a33-af99-c950c118daf3" />

Step 6: Query with Athena (Analytics) 
=


Athena lets you run SQL directly on S3 data. 

1. Go to Athena Console. 

2. Set Query result location: e.g., s3://athena-query-results-bucket/. 

3. In Database, select ordersdb. 

Example Queries: 

SELECT Customer, SUM(Amount) AS TotalSpent 

FROM orders_shipped 

WHERE lower(Status) = 'shipped' 

GROUP BY Customer 

ORDER BY TotalSpent DESC 

LIMIT 20;

