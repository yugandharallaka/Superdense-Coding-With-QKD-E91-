import os
from flask import Flask, request, jsonify
from flask_cors import CORS
from qiskit import QuantumCircuit, QuantumRegister, ClassicalRegister, transpile
from qiskit_ibm_runtime import QiskitRuntimeService, SamplerV2 as Sampler
from qiskit.providers.exceptions import QiskitBackendNotFoundError
from dotenv import load_dotenv
from pymongo import MongoClient
from urllib.parse import quote_plus
import certifi

# ==============================
# Flask Setup
# ==============================

app = Flask(__name__)
CORS(app, origins=["http://localhost:5173"])

# ==============================
# Load Environment Variables
# ==============================

load_dotenv()

TOKEN = os.getenv("IBM_TOKEN")
INSTANCE = os.getenv("IBM_INSTANCE")

if not TOKEN or not INSTANCE:
    raise ValueError("Missing IBM_TOKEN or IBM_INSTANCE in .env")

print("🔗 Connecting to IBM Quantum...")

try:
    service = QiskitRuntimeService(
        channel="ibm_quantum_platform",
        token=TOKEN,
        instance=INSTANCE
    )
    backend = service.backend("ibm_torino")
    print(f"✅ Connected to backend: {backend.name}")
except Exception as e:
    print(f"⚠ ibm_torino not available ({e}). Using least busy simulator...")
    try:
        backend = service.least_busy(simulator=True, operational=True)
        print(f"✅ Using fallback backend: {backend.name}")
    except Exception as fallback_error:
        raise RuntimeError(f"Failed to connect to IBM Quantum: {fallback_error}")

print()

# ==============================
# MongoDB Setup
# ==============================

MONGO_USER = os.getenv("MONGO_USER")
MONGO_PASSWORD = os.getenv("MONGO_PASSWORD")
MONGO_CLUSTER_URL = os.getenv("MONGO_CLUSTER_URL")

if not all([MONGO_USER, MONGO_PASSWORD, MONGO_CLUSTER_URL]):
    raise ValueError("Missing MongoDB credentials in .env")

encoded_password = quote_plus(MONGO_PASSWORD)
MONGO_URI = f"mongodb+srv://{MONGO_USER}:{encoded_password}@{MONGO_CLUSTER_URL}/?retryWrites=true&w=majority"

try:
    client = MongoClient(MONGO_URI, tlsCAFile=certifi.where())
    client.admin.command("ping")  # modern connectivity check
    db = client.quantum_jobs
    collection = db.jobs

    # Prevent duplicate job entries
    collection.create_index("job_id", unique=True)

    print("✅ Connected to MongoDB Atlas.\n")
except Exception as e:
    raise RuntimeError(f"MongoDB connection failed: {e}")

# ==============================
# Helper Functions
# ==============================

def build_sdc_circuit(bits: str, index: int) -> QuantumCircuit:
    alice_q = QuantumRegister(1, f"alice_q{index}")
    bob_q = QuantumRegister(1, f"bob_q{index}")
    classical_res = ClassicalRegister(2, f"result_c{index}")
    qc = QuantumCircuit(alice_q, bob_q, classical_res)

    # Entanglement
    qc.h(alice_q[0])
    qc.cx(alice_q[0], bob_q[0])
    qc.barrier()

    # Encoding
    if bits[1] == "1":
        qc.x(alice_q[0])
    if bits[0] == "1":
        qc.z(alice_q[0])
    qc.barrier()

    # Decoding
    qc.cx(alice_q[0], bob_q[0])
    qc.h(alice_q[0])
    qc.barrier()

    qc.measure(bob_q[0], classical_res[0])
    qc.measure(alice_q[0], classical_res[1])

    return qc


def int_to_twos_complement(n: int, bits: int) -> str:
    if n < 0:
        n = (1 << bits) + n
    return format(n, f"0{bits}b")

# ==============================
# Route: Submit Quantum Jobs
# ==============================

@app.route("/sdc/send", methods=["GET"])
def send_sdc():
    try:
        lat = float(request.args.get("latitude"))
        lon = float(request.args.get("longitude"))
        restricted_status = int(request.args.get("restricted_status"))

        if restricted_status not in (0, 1):
            return jsonify({"error": "restricted_status must be 0 or 1"}), 400

        # Scale for precision
        lat_int = int(round(lat * 1e5))
        lon_int = int(round(lon * 1e5))

        DATA_BITS = 32

        lat_bin = int_to_twos_complement(lat_int, DATA_BITS)
        lon_bin = int_to_twos_complement(lon_int, DATA_BITS)
        status_bin = format(restricted_status, "01b")

        message = lat_bin + lon_bin + status_bin

        # Ensure even length
        if len(message) % 2 != 0:
            message += "0"

        chunks = [message[i:i+2] for i in range(0, len(message), 2)]

        sampler = Sampler(backend)
        job_ids = []

        for i, bits in enumerate(chunks):
            qc = build_sdc_circuit(bits, i)
            transpiled_qc = transpile(qc, backend=backend, optimization_level=1)

            job = sampler.run([transpiled_qc], shots=1024)
            job_id = job.job_id()
            job_ids.append(job_id)

            collection.insert_one({
                "job_id": job_id,
                "status": "pending",
                "chunk_index": i,
                "total_chunks": len(chunks)
            })

            print(f"✅ Submitted chunk {i+1}/{len(chunks)} → {job_id}")

        return jsonify({
            "message": "All jobs submitted successfully.",
            "job_ids": job_ids,
            "binary_message": message
        }), 200

    except Exception as e:
        print(f"❌ Error in /sdc/send: {e}")
        return jsonify({"error": str(e)}), 500

# ==============================
# Run Server
# ==============================

if __name__ == "__main__":
    print("🚀 Starting Flask sender server on http://0.0.0.0:5005")
    app.run(
        host="0.0.0.0",
        port=5005,
        debug=False,
        use_reloader=False
    )
