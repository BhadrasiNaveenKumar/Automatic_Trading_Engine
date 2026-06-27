# -*- coding: utf-8 -*-
"""
Created on Mon May  4 21:56:06 2026

@author: bhadr
"""
import pandas as pd
import numpy as np
import yfinance as yf
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_squared_error


stock_name='RELIANCE.NS'
data = yf.download(stock_name, start="2018-01-01", end="2026-04-30", auto_adjust=True,group_by='column',progress=False)
data.columns = data.columns.get_level_values(0)
df=data[['Open','High','Low','Close']]
df=pd.DataFrame(df)

#create lag feature

df['close_lag_1']=df['Close'].shift(1)
df['close_lag_2']=df['Close'].shift(2)
df['MA5']=df['Close'].rolling(window=5).mean()
df=df.dropna()

#train, test data

X=df[['close_lag_1','close_lag_2','MA5']]
Y=df['Close']
x_train,x_test,y_train,y_test=train_test_split(X,Y,test_size=0.30, shuffle=False)

model=LinearRegression()
model.fit(x_train,y_train)
y_predict=model.predict(x_test)

rmse=np.sqrt(mean_squared_error(y_test,y_predict))
direction_accuracy=np.mean((y_predict[1:]-y_predict[:-1])*(y_test.values[1:]-y_test.values[:-1])>0)

def walk_forward_backtest(df,feature,target,train_size=0.7,step_size=30):
    results=[]
    n=len(df)
    initial_train=int(train_size*n)
    for start in range(initial_train,n,step_size):
        train=df.iloc[:start]
        test=df.iloc[start:start+step_size]
        x_train,y_train=train[feature],train[target]
        x_test,y_test=test[feature],test[target]
        model=LinearRegression()
        model.fit(x_train,y_train)
        y_predict=model.predict(x_test)
        RMSE=np.sqrt(mean_squared_error(y_test, y_predict))
        direct_accuracy=np.mean((np.diff(y_predict)*np.diff(y_test.values))>0)
        results.append({
            
                        "Start":test.index[0],
                        "End":test.index[-1],
                        "rmse":RMSE,
                        "Direction_acc":direct_accuracy
            
            
            })
        return pd.DataFrame(results)
    
    
    
feature=['close_lag_1','close_lag_2','MA5']
target='Close'
results=walk_forward_backtest(df,feature,target,train_size=0.7,step_size=30)


print(results.head())
print(results['rmse'])
print(results['Direction_acc'])