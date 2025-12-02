import pandas as pd
import numpy as np 
from sklearn.decomposition import PCA
from sklearn.preprocessing import StandardScaler, MinMaxScaler, RobustScaler, Normalizer

def scaler_fit(dataset:np.ndarray|str, type:int=1, is_file:bool=False):
    if is_file is True:
        data = pd.read_csv(dataset)
        if 'Time' in data.columns:
            data.drop('Time', inplace=True, axis=1)
        columns = data.columns
        data = data.to_numpy()
    else:
        columns = None
        data = dataset
    if type==1:
        scaler = StandardScaler()
    elif type==2:
        scaler = MinMaxScaler()
    elif type==3:
        scaler = RobustScaler()
    elif type==4:
        scaler = Normalizer()
    else:
        return (data, None)
    data = scaler.fit_transform(data)
    return (data, scaler, columns)


def scaler_transform(dataset:np.ndarray|str, scaler:StandardScaler|MinMaxScaler|RobustScaler|Normalizer|None, is_file:bool=False):
    if is_file is True:
        data = pd.read_csv(dataset)
        if 'Time' in data.columns:
            data.drop('Time', inplace=True, axis=1)
        data = data.to_numpy()
    else:
        data = dataset
    if scaler == None:
        return data
    return scaler.transform(data)


def pca_fit(dataset:np.ndarray|str, components:int=5, is_file:bool=False):
    if is_file is True:
        data = pd.read_csv(dataset)
        if 'Time' in data.columns:
            data.drop('Time', inplace=True, axis=1)
        data = data.to_numpy()
    else:
        data = dataset
    pca = PCA(n_components=components)
    data = pca.fit_transform(data)
    return (data, pca)


def pca_transform(dataset:np.ndarray|str, pca:PCA|None, is_file:bool=False):
    if is_file is True:
        data = pd.read_csv(dataset)
        if 'Time' in data.columns:
            data.drop('Time', inplace=True, axis=1)
        data = data.to_numpy()
    else:
        data = dataset
    if pca is None:
        return data
    return pca.transform(data)








