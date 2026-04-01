import pandas as pd
from pathlib import Path
import os

#dfinir les chemins
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / 'data'
INPUT_FILE = DATA_DIR / 'transaction.csv'
OUTPUT_FILE = DATA_DIR / 'transaction_TTC.csv'

#charger le fichier CSV
df =pd.read_csv(INPUT_FILE)

#ajouter une colonne montant_TTC
df['montant_TTC'] = df['Montant'] * 1.2
#filtrer les transactions supérieures à 100 euros TTC
df_filtered = df[df['montant_TTC'] > 100]
#enregistrer le dataframe filtré dans un nouveau fichier CSV
df_filtered.to_csv(OUTPUT_FILE, index=False)

#afficher un resumé statistique
print(df_filtered.describe())  
print(f"Fichier enregistré sous : {OUTPUT_FILE}")

#afficher les 5 premières lignes du dataframe filtré
print(df_filtered.head())

#trier par montant_TTC décroissant
df_sorted = df_filtered.sort_values(by='montant_TTC', ascending=False)
print("Transactions triées par montant_TTC décroissant :")
print(df_sorted.head())

#Ajouter une collonne categorie
def categorize_transaction(amount):
    if amount < 200:
        return 'Petit'
    elif amount < 500:
        return 'Moyen'
    else:
        return 'Grand'
#Appliquer la fonction de catégorisation
df_sorted['categorie'] = df_sorted['montant_TTC'].apply(categorize_transaction)
print("Transactions avec catégorie :")
print(df_sorted.head())

#calculer la somme totale des montants_TTC par catégorie
total_by_category = df_sorted.groupby('categorie')['montant_TTC'].sum()
print("Somme totale des montants_TTC par catégorie :")
print(total_by_category)

#creer un graphique des montants_TTC par catégorie
import matplotlib.pyplot as plt
total_by_category.plot(kind='bar')
plt.title('Somme totale des montants_TTC par catégorie')
plt.xlabel('Catégorie')
plt.ylabel('Montant TTC (€)')
plt.savefig(DATA_DIR / 'montants_par_categorie.png')    
plt.show()  
#afficher un message de fin
print("ETL terminé avec succès.")