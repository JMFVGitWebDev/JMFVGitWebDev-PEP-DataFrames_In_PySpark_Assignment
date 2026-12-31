#First, I must import the necessary items.
from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from pyspark.sql.functions import when, col

#Next, I create my SparkSession and set my app name to something relevant to the assignment.
spark = SparkSession.builder.appName("DataFramesInPySparkAssignment").getOrCreate()

#Now I can create the initial DataFrame by reading the CSV file specified in the assignment instructions.
#I also make sure to set header=True so that the first line of columns in the CSV is used as the header for the DataFrame and inferSchema=True so that the schema is automatically assessed from the data ingested from the CSV.
df = spark.read.csv('people.csv', header=True, inferSchema=True)\

#Show the first few rows of the newly created DataFrame using the show() action and giving it an argument of 2, as specified in the assignment instructions.
print("These are the first couple of rows in the initial DataFrame I have just created:")
df.show(2)
print()

#Print the schema using the printSchema() operation, as specified in the assignment instructions.
print("This is the schema of this same initial DataFrame:")
df.printSchema()
print()

#Count the DataFrame's records using the count() action, as specified in the assignment instructions.

print("The count of records inside this initial DataFrame is " + str(df.count()) + ".")
print()

#Create a DataFrame containing only New York records, as specified in the assignment instructions.
#Using the filter() transformation, I'm able to include in the newly created DataFrame only records whose value for the 'city' attribute is 'New York' as shown by the condition that filter() takes as an argument below.
#Using the select() transformation, I can limit the columns that make up the new DataFrame I am creating to only "name" and "salary", as specified in the assignment instructions.
print("This is a DataFrame based on the initial one that displays only records whose city is New York:")
df_filtered = df.filter(df.city == "New York").select("name", "salary")
#Display the new DataFrame using the show() action.
df_filtered.show()
print()

#Print the New York records using the count() action, as specified in the assignment instructions.
print("The count of records inside this new New York-only DataFrame is " + str(df_filtered.count()) + ".")
print()

#Calculate the average salary of the New York records using the select() transformation, as specified in the assignment instructions.
#Inside the select() transformation, the aggregate function avg() calculates this average salary. Because it is the only column specified in the select() transformation, it is the only column that will be shown.
#Finally, the show() action displays the result of this new column created by select() and this aggregate function done by avg().
print(f"The average salary of all New Yorkers found in the data is ${df_filtered.select(f.avg('salary')).first()[0]:.2f}")

print()

#Using the groupBy() transformation, I'm able to create records in terms of each different city that exists in the data.
#I can also use agg() transformation to wrap a function that will perform the task at hand, which in this case is average salary per city.
#Once again, I am using the avg() aggregate function on the field "salary", and now I am incorporating the alias() transformation to explicitly name this average salary field being created as "average_salary".
#I am using the orderBy() transformation to sort the results by this "average_salary" column in conjunction with the desc() function to make sure the results are sorted by average salary descending as specified in the assignment instructions.
#Finally, I make use of the show() action once again to print the results to the console.
print("This is the average salary of each city found in the data:")
df.groupBy("city").agg(
    f.avg("salary").alias("average_salary"),
).orderBy(f.col("average_salary").desc()).show()
print()

#Because I have to add a column called "income_bracket" per the assignment instructions, I am creating a new DataFrame based on the original one.
#Using the withColumn() transformation, I am creating this new column and then populating its values by giving it as an argument an expression that incorporates the logic specified in the project instructions.
print("This is a new DataFrame which adds the column 'income_bracket' to the initial DataFrame which is made up of categories based on each individual's salary:")
df_addedcolumn = df.withColumn(
    "income_bracket",
    when(col("salary") < 80000.0, "Low")
    .when(col("salary") >= 100000.0, "High")
    .otherwise("Mid")
)

#I use the show() action again to print the new DataFrame to the console.
df_addedcolumn.show()
print()

#I create yet another DataFrame using the groupBy() transformation and then the count() action to get the count of each income bracket value as specified in the assignment instructions.
income_bracket_counts_df = df_addedcolumn.groupBy("income_bracket").count()

#Finally, I display the results of my counting of each income bracket using the show() action once again.
print("This is a DataFrame that displays the frequency of each income bracket category:")
income_bracket_counts_df.show()
