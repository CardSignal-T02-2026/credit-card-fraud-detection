# Transaction Data

source = [https://huggingface.co/datasets/Nedal-Shoqo123/credit-card-fraud-detection](https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions?utm_source=chatgpt.com&select=credit_card_transactions-ibm_v2.csv
)

data uploaded to https://www.backblaze.com/cloud-storage.

because the file is big (2.2GB)


### Example Transaction Record

Below is an example of a single transaction from the dataset.

| Column | Value |
|--------|-------|
| User | 0 |
| Card | 0 |
| Year | 2002 |
| Month | 9 |
| Day | 1 |
| Time | 06:21 |
| Amount | $134.09 |
| Use Chip | Swipe Transaction |
| Merchant Name | 3527213246127876953 |
| Merchant City | La Verne |
| Merchant State | CA |
| Zip | 91750 |
| MCC | 5300 |
| Errors? | Empty |
| Is Fraud? | No |

### Raw CSV Representation

```csv
User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant Name,Merchant City,Merchant State,Zip,MCC,Errors?,Is Fraud?
0,0,2002,9,1,06:21,$134.09,Swipe Transaction,3527213246127876953,La Verne,CA,91750,5300,,No
```

This folder will contain a small sample of synthetic credit card transactions
for testing the CardSignal pipeline. Once the dataset is selected, we will
document its source, license, and fields here.
