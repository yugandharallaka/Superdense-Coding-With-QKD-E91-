import os
import json
from flask import Flask, request, jsonify, Response, stream_with_context
from flask_cors import CORS
from pymongo import MongoClient
from urllib.parse import quote_plus
from dotenv import load_dotenv
import certifi

from qiskit import QuantumCircuit, QuantumRegister, ClassicalRegister, transpile
from qiskit_ibm_runtime import QiskitRuntimeService, SamplerV2 as Sampler
from qiskit.providers.exceptions import QiskitBackendNotFoundError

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
    raise ValueError("Missing IBM credentials in .env")

print("🔗 Connecting to IBM Quantum...")
service = QiskitRuntimeService(
    channel="ibm_quantum_platform",
    token=TOKEN,
    instance=INSTANCE
)

# Backend selection
try:
    backend = service.backend("ibm_torino")
    print("✅ Connected to ibm_torino")
except QiskitBackendNotFoundError:
    print("⚠ Falling back to simulator...")
    backend = service.least_busy(simulator=True, operational=True)

print(f"✅ Using backend: {backend.name}\n")

# ==============================
# MongoDB Setup
# ==============================

username = os.getenv("MONGO_USER")
password = quote_plus(os.getenv("MONGO_PASSWORD"))
cluster_url = os.getenv("MONGO_CLUSTER_URL")

MONGO_URI = f"mongodb+srv://{username}:{password}@{cluster_url}/?retryWrites=true&w=majority"

client = MongoClient(MONGO_URI, tlsCAFile=certifi.where())
db = client.quantum_jobs
collection = db.jobs

print("✅ Connected to MongoDB Atlas\n")

# ==============================
# Helper Functions
# ==============================

def build_sdc_circuit(bits: str) -> QuantumCircuit:
    alice_q = QuantumRegister(1)
    bob_q = QuantumRegister(1)
    classical_res = ClassicalRegister(2)
    qc = QuantumCircuit(alice_q, bob_q, classical_res)

    # Create Bell pair
    qc.h(alice_q[0])
    qc.cx(alice_q[0], bob_q[0])

    # Encode
    if bits[1] == "1":
        qc.x(alice_q[0])
    if bits[0] == "1":
        qc.z(alice_q[0])

    # Decode
    qc.cx(alice_q[0], bob_q[0])
    qc.h(alice_q[0])

    qc.measure(bob_q[0], classical_res[0])
    qc.measure(alice_q[0], classical_res[1])

    return qc


def int_to_twos_complement(n: int, bits: int) -> str:
    if n < 0:
        n = (1 << bits) + n
    return format(n, f"0{bits}b")


def twos_complement_to_int(bin_str: str) -> int:
    bits = len(bin_str)
    if bin_str[0] == '1':
        return int(bin_str, 2) - (1 << bits)
    return int(bin_str, 2)

# ==============================
# ROUTE 1: SEND (Submit Jobs)
# ==============================

@app.route("/sdc/send", methods=["GET"])
def send_sdc():
    try:
        lat = float(request.args.get("latitude", "0.0"))
        lon = float(request.args.get("longitude", "0.0"))
        restricted_status = int(request.args.get("restricted_status", "0"))

        lat_int = int(round(lat * 1e3))
        lon_int = int(round(lon * 1e3))

        LAT_BITS, LON_BITS = 18, 19

        lat_bin = int_to_twos_complement(lat_int, LAT_BITS)
        lon_bin = int_to_twos_complement(lon_int, LON_BITS)
        status_bin = format(restricted_status, "01b")

        message = lat_bin + lon_bin + status_bin
        chunks = [message[i:i+2] for i in range(0, len(message), 2)]

        sampler = Sampler(backend)
        job_ids = []

        for bits in chunks:
            qc = build_sdc_circuit(bits)
            transpiled_qc = transpile(qc, backend=backend)
            job = sampler.run([transpiled_qc], shots=1024)

            job_id = job.job_id()
            job_ids.append(job_id)

            collection.insert_one({
                "job_id": job_id,
                "status": "pending"
            })

        return jsonify({
            "message": "Jobs submitted successfully",
            "job_ids": job_ids
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ==============================
# ROUTE 2: RECEIVE (SSE Stream)
# ==============================

@app.route("/sdc/receive-stream")
def receive_stream():

    def generate():

        def send(data):
            return f"data: {json.dumps(data)}\n\n"

        pending_jobs = list(collection.find({"status": "pending"}))

        if not pending_jobs:
            yield send({"type": "error", "message": "No pending jobs found"})
            return

        yield send({"type": "start", "total_jobs": len(pending_jobs)})

        full_binary = ""

        for index, job_doc in enumerate(pending_jobs):

            job_id = job_doc["job_id"]

            yield send({
                "type": "progress",
                "job_id": job_id,
                "current_job": index + 1,
                "total_jobs": len(pending_jobs),
                "message": "Fetching result..."
            })

            job = service.job(job_id)
            result = job.result(timeout=600)

            counts = result[0].data.meas.get_counts()
            most_probable = max(counts, key=counts.get)

            full_binary += most_probable

            collection.update_one(
                {"_id": job_doc["_id"]},
                {"$set": {"status": "completed"}}
            )

        status_bit = full_binary[-1]
        body = full_binary[:-1]

        LAT_BITS, LON_BITS = 18, 19

        lat_bin = body[:LAT_BITS]
        lon_bin = body[LAT_BITS:LAT_BITS + LON_BITS]

        lat = twos_complement_to_int(lat_bin) / 1e3
        lon = twos_complement_to_int(lon_bin) / 1e3

        result_payload = {
            "latitude": lat,
            "longitude": lon,
            "restricted_status": "Restricted" if status_bit == "1" else "Not Restricted",
            "full_binary": full_binary
        }

        yield send({"type": "done", "result": result_payload})

    return Response(stream_with_context(generate()), mimetype="text/event-stream")


# ==============================
# Run Server
# ==============================

if __name__ == "__main__":
    print("🚀 Starting SDC Server on http://0.0.0.0:5006")
    app.run(
        host="0.0.0.0",
        port=5006,
        debug=False,
        use_reloader=False
    )
