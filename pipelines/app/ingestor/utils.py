def print_df(df, n=2):
    try:
        print("-" * 50)
        print("Patitions: ", df.rdd.getNumPartitions())
        df.printSchema()
        df.show(n=n)
        print("-" * 50)
    except Exception as e:
        print("Cannot show dataframe: ", str(e))
