import os
import json
from flask import Flask, Response, stream_with_context
from flask_cors import CORS
from pymongo import MongoClient
from urllib.parse import quote_plus
from qiskit_ibm_runtime import QiskitRuntimeService
from dotenv import load_dotenv
import certifi

# ==============================
# Flask Setup
# ==============================

app = Flask(__name__)
CORS(app)

# ==============================
# Load Environment Variables
# ==============================

load_dotenv()

TOKEN = os.getenv("IBM_TOKEN")
INSTANCE = os.getenv("IBM_INSTANCE")

if not TOKEN or not INSTANCE:
    raise ValueError("❌ IBM_TOKEN or IBM_INSTANCE missing in .env")

print("🔗 Connecting to IBM Quantum as Bob...")
service = QiskitRuntimeService(
    channel="ibm_quantum_platform",
    token=TOKEN,
    instance=INSTANCE
)
print("✅ Connected to IBM Quantum.\n")

# ==============================
# MongoDB Setup
# ==============================

MONGO_USER = os.getenv("MONGO_USER")
MONGO_PASSWORD = os.getenv("MONGO_PASSWORD")
MONGO_CLUSTER_URL = os.getenv("MONGO_CLUSTER_URL")

if not MONGO_USER or not MONGO_PASSWORD or not MONGO_CLUSTER_URL:
    raise ValueError("❌ MongoDB credentials missing in .env")

password = quote_plus(MONGO_PASSWORD)

MONGO_URI = f"mongodb+srv://{MONGO_USER}:{password}@{MONGO_CLUSTER_URL}/?retryWrites=true&w=majority"

client = MongoClient(MONGO_URI, tlsCAFile=certifi.where())
db = client.quantum_jobs
collection = db.jobs

print("✅ Connected to MongoDB Atlas.\n")

# ==============================
# Helper Function
# ==============================

def twos_complement_to_int(bin_str: str) -> int:
    bits = len(bin_str)
    if bits == 0:
        return 0
    if bin_str[0] == "1":
        return int(bin_str, 2) - (1 << bits)
    return int(bin_str, 2)

# ==============================
# SSE Route
# ==============================

@app.route("/sdc/receive-stream")
def receive_sdc_stream():

    def generate():

        def send(data):
            return f"data: {json.dumps(data)}\n\n"

        try:
            print("📥 Fetching pending jobs from MongoDB...")
            pending_jobs = list(collection.find({"status": "pending"}))
            print(f"➡ Found {len(pending_jobs)} pending jobs.")

            if not pending_jobs:
                yield send({"type": "error", "message": "No pending jobs found."})
                return

            pending_jobs.sort(key=lambda doc: doc["_id"].generation_time)

            total_jobs = len(pending_jobs)
            yield send({"type": "start", "total_jobs": total_jobs})

            full_binary = ""

            for index, job_doc in enumerate(pending_jobs):

                job_id = job_doc["job_id"]

                yield send({
                    "type": "progress",
                    "job_id": job_id,
                    "current_job": index + 1,
                    "total_jobs": total_jobs,
                    "message": "Retrieving result from IBM Quantum..."
                })

                try:
                    job = service.job(job_id)
                    result = job.result(timeout=600)

                    # Safer way to extract counts
                    try:
                        counts = result[0].data.meas.get_counts()
                    except:
                        creg_data = next(iter(result[0].data.values()))
                        counts = creg_data.get_counts()

                    if not counts:
                        raise ValueError("Counts dictionary empty")

                    most_probable = max(counts, key=counts.get)
                    full_binary += most_probable

                    yield send({
                        "type": "progress",
                        "job_id": job_id,
                        "current_job": index + 1,
                        "total_jobs": total_jobs,
                        "status": "success",
                        "message": f"Decoded bits: {most_probable}"
                    })

                    collection.update_one(
                        {"_id": job_doc["_id"]},
                        {"$set": {"status": "completed"}}
                    )

                except Exception as e:
                    print(f"⚠ Job {job_id} failed: {e}")

                    yield send({
                        "type": "progress",
                        "job_id": job_id,
                        "current_job": index + 1,
                        "total_jobs": total_jobs,
                        "status": "error",
                        "message": str(e)
                    })

                    collection.update_one(
                        {"_id": job_doc["_id"]},
                        {"$set": {"status": "error", "error_message": str(e)}}
                    )

            if not full_binary:
                yield send({"type": "error", "message": "No valid results decoded."})
                return

            # ==============================
            # Final Decoding
            # ==============================

            status_bit = full_binary[-1]
            body = full_binary[:-1]

            LAT_BITS = 18
            LON_BITS = 19

            lat_bin = body[:LAT_BITS]
            lon_bin = body[LAT_BITS:LAT_BITS + LON_BITS]

            lat = twos_complement_to_int(lat_bin) / 1e3
            lon = twos_complement_to_int(lon_bin) / 1e3

            final_result = {
                "latitude": lat,
                "longitude": lon,
                "restricted_status": "Restricted" if status_bit == "1" else "Not Restricted",
                "full_binary": full_binary
            }

            yield send({"type": "done", "result": final_result})

        except Exception as e:
            print(f"❌ Fatal stream error: {e}")
            yield send({"type": "error", "message": str(e)})

    return Response(
        stream_with_context(generate()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive"
        }
    )

# ==============================
# Run Server
# ==============================

if __name__ == "__main__":
    print("🚀 Starting Flask receiver server on http://0.0.0.0:5006")
    app.run(
        host="0.0.0.0",
        port=5006,
        debug=False,
        use_reloader=False
    )
