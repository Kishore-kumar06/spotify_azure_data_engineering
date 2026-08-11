class Reusable:
    
    def dropColumns(df, columns):
        return df.drop(*columns)
    
    def dropDuplicates(self, df, columns):
        return df.dropDuplicates(columns)
  