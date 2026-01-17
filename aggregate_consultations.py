import os
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

# ==============================
# CLIENT DATABASE CONNECTIONS
# ==============================
CLIENTS = [
    {
        "siteCode": "CCARE",
        "uri": os.getenv("CCARE_URI"),
        "db": "ccare"
    },
    {
        "siteCode": "WELLBE_ESIS",
        "uri": os.getenv("WELLBE_ESIS_URI"),
        "db": "wellbeesis"
    },
    {
        "siteCode": "BLOSSOM_ERP",
        "uri": os.getenv("BLOSSOM_ERP_URI"),
        "db": "blossomerp"
    },
    {
        "siteCode": "MMU",
        "uri": os.getenv("MMU_URI"),
        "db": "blossommmu"
    },
    {
        "siteCode": "ELBIT",
        "uri": os.getenv("ELBIT_URI"),
        "db": "elbit"
    },
    {
        "siteCode": "PHC",
        "uri": os.getenv("PHC_URI"),
        "db": "wellbe"
    },
    {
        "siteCode": "WELLBE_ERP",
        "uri": os.getenv("WELLBE_ERP_URI"),
        "db": "wellbeerp"
    },
]


# ==============================
# MASTER DATABASE
# ==============================
MASTER_URI = os.getenv("MASTER_URI")
MASTER_DB = "master"


CONSULT_COLLECTION = "consultation_metrics_v2"
CAMP_COLLECTION = "camp_metrics"

master_client = MongoClient(MASTER_URI)
consult_master = master_client[MASTER_DB][CONSULT_COLLECTION]
camp_master = master_client[MASTER_DB][CAMP_COLLECTION]

consult_ops = []
camp_ops = []

for client in CLIENTS:
    if not client["uri"]:
        raise ValueError(f"Missing Mongo URI for {client['siteCode']}")


# ==============================
# PROCESS EACH CLIENT
# ==============================
for client in CLIENTS:
    print(f"🔄 Processing {client['siteCode']}")

    client_client = MongoClient(client["uri"])
    db = client_client[client["db"]]

    # --------------------------
    # 1️⃣ CONSULTATION METRICS
    # --------------------------
    consultationitems = db["consultationitems"]

    consult_pipeline = [
        {
            "$match": {
                "status": "completed",
                "createdAt": {"$type": "date"}
            }
        },
        {
            "$group": {
                "_id": {
                    "$dateTrunc": {
                        "date": "$createdAt",
                        "unit": "day",
                        "timezone": "Asia/Kolkata"
                    }
                },
                "total": {"$sum": 1}
            }
        }
    ]

    for row in consultationitems.aggregate(consult_pipeline, allowDiskUse=True):
        consult_ops.append(
            UpdateOne(
                {
                    "siteCode": client["siteCode"],
                    "date": row["_id"]
                },
                {
                    "$set": {
                        "siteCode": client["siteCode"],
                        "date": row["_id"],  # REAL DATE
                        "totalConsultations": row["total"],
                        "updatedAt": datetime.now(timezone.utc)
                    }
                },
                upsert=True
            )
        )

    # --------------------------
    # 2️⃣ CAMP METRICS
    # --------------------------
    camps = db["campscreeninglists"]

    camp_pipeline = [
        {
            "$match": {
                "screeningDate": {"$type": "date"},
                "patientId": {"$exists": True}
            }
        },
        {
            "$group": {
                "_id": {
                    "date": {
                        "$dateTrunc": {
                            "date": "$screeningDate",
                            "unit": "day",
                            "timezone": "Asia/Kolkata"
                        }
                    },
                    "patientId": "$patientId"
                }
            }
        },
        {
            "$group": {
                "_id": "$_id.date",
                "distinctPatients": {"$sum": 1}
            }
        }
    ]

    for row in camps.aggregate(camp_pipeline, allowDiskUse=True):
        camp_ops.append(
            UpdateOne(
                {
                    "siteCode": client["siteCode"],
                    "date": row["_id"]
                },
                {
                    "$set": {
                        "siteCode": client["siteCode"],
                        "date": row["_id"],  # REAL DATE
                        "distinctPatients": row["distinctPatients"],
                        "updatedAt": datetime.now(timezone.utc)
                    }
                },
                upsert=True
            )
        )

# ==============================
# WRITE TO MASTER DB
# ==============================
if consult_ops:
    consult_master.bulk_write(consult_ops)

if camp_ops:
    camp_master.bulk_write(camp_ops)

print("✅ Consultation & Camp metrics aggregation completed")
