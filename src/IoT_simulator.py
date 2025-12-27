import uuid, random, json, time
from datetime import datetime

# Configuration
volume_path = "/Volumes/workspace/crop_project/iot_landing_zone/"

print(f"Generating 5,000 files in {volume_path}...")

# Fast file generation
for i in range(5000):
    data = {
        "event_id": str(uuid.uuid4()),
        "device_id": f"sensor_{random.randint(1, 10)}",
        "soil_moisture": round(random.uniform(10, 90), 2),
        "water_level": round(random.uniform(0, 100), 2),
        "timestamp": datetime.now().isoformat()
    }
    # Using put for speed
    dbutils.fs.put(f"{volume_path}dev_test_{i}.json", json.dumps(data), True)
    
    if i % 1000 == 0:
        print(f"Uploaded {i} files...")

print("✅ Simulation Complete. 5,000 files ready for ingestion.")