import os
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

# ==============================
# UTILS
# ==============================
def require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"❌ Missing environment variable: {name}")
    return value


def mongo_client(uri: str) -> MongoClient:
    return MongoClient(
        uri,
        serverSelectionTimeoutMS=15000,
        connectTimeoutMS=15000
    )


# ==============================
# MASTER DATABASE
# ==============================
MASTER_URI = require_env("MASTER_URI")
MASTER_DB = "master"

CONSULT_COLLECTION = "consultation_metrics_v2"
CAMP_COLLECTION = "camp_metrics"

master_client = mongo_client(MASTER_URI)
consult_master = master_client[MASTER_DB][CONSULT_COLLECTION]
camp_master = master_client[MASTER_DB][CAMP_COLLECTION]

consult_ops = []
camp_ops = []

# ==============================
# CLIENT DATABASES
# ==============================
CLIENTS = [
    {"siteCode": "CCARE", "uri": require_env("CCARE_URI"), "db": "ccare"},
    {"siteCode": "WELLBE_ESIS", "uri": require_env("WELLBE_ESIS_URI"), "db": "wellbeesis"},
    {"siteCode": "BLOSSOM_ERP", "uri": require_env("BLOSSOM_ERP_URI"), "db": "blossomerp"},
    {"siteCode": "MMU", "uri": require_env("MMU_URI"), "db": "blossommmu"},
    {"siteCode": "ELBIT", "uri": require_env("ELBIT_URI"), "db": "elbit"},
    {"siteCode": "PHC", "uri": require_env("PHC_URI"), "db": "wellbe"},
    {"siteCode": "WELLBE_ERP", "uri": require_env("WELLBE_ERP_URI"), "db": "wellbeerp"},
]

# ==============================
# PROCESS EACH CLIENT
# ==============================
for client in CLIENTS:
    site = client["siteCode"]
    print(f"🔄 Processing {site}")

    try:
        client_client = mongo_client(client["uri"])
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
                    {"siteCode": site, "date": row["_id"]},
                    {
                        "$set": {
                            "siteCode": site,
                            "date": row["_id"],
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
                    {"siteCode": site, "date": row["_id"]},
                    {
                        "$set": {
                            "siteCode": site,
                            "date": row["_id"],
                            "distinctPatients": row["distinctPatients"],
                            "updatedAt": datetime.now(timezone.utc)
                        }
                    },
                    upsert=True
                )
            )

        client_client.close()
        print(f"✅ Completed {site}")

    except Exception as e:
        print(f"❌ Failed for {site}: {e}")

# ==============================
# WRITE TO MASTER DB
# ==============================
if consult_ops:
    consult_master.bulk_write(consult_ops)

if camp_ops:
    camp_master.bulk_write(camp_ops)

master_client.close()

print("🎉 Consultation & Camp metrics aggregation completed successfully")
