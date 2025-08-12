"""
generate_healthcare_dataset.py
Generates a 500,000-row synthetic healthcare encounters CSV (single file).
- Streaming (chunked) write to avoid high memory use.
- Deterministic attributes based on IDs so repeated IDs have consistent attributes.
- Parameters configurable at top of file.
"""

import csv
import random
import datetime as dt
import os
from math import ceil

# -----------------------
# CONFIG
# -----------------------
TOTAL_ROWS = 500_000            # total output rows
REPEAT_PCT = 0.05               # fraction of rows that should be repeat visits (5% -> 0.05)
CHUNK_SIZE = 50_000             # rows written per chunk (tweak for memory/speed)
OUTPUT_CSV = "healthcare_500k.csv"
SEED = 42                       # master seed for reproducibility

# Derived numbers (explicit arithmetic shown)
# 500000 * 0.05 = 25,000 repeat rows
REPEAT_COUNT = int(TOTAL_ROWS * REPEAT_PCT)     # 25_000
UNIQUE_PATIENTS = TOTAL_ROWS - REPEAT_COUNT    # 475_000

# Pools sizes (small pools for doctors/procedures etc)
NUM_DOCTORS = 800
NUM_DEPARTMENTS = 20
NUM_DIAGNOSES = 1200
NUM_PROCEDURES = 600
NUM_MEDICATIONS = 800
NUM_INSURERS = 80
NUM_TEST_TYPES = 150
# -----------------------

random.seed(SEED)
end_date = dt.date(2025, 8, 12)   # dataset end date (today for example)
start_date = dt.date(2018, 1, 1)

# Small sample lists used for readable values (expand if you want)
FIRST_NAMES = ["James","Mary","John","Patricia","Robert","Jennifer","Michael","Linda","William","Elizabeth",
               "David","Barbara","Richard","Susan","Joseph","Jessica","Thomas","Sarah","Charles","Karen",
               "Christopher","Nancy","Daniel","Lisa","Matthew","Betty","Anthony","Margaret","Mark","Sandra",
               "Donald","Ashley","Steven","Kimberly","Paul","Emily","Andrew","Donna","Joshua","Michelle",
               "Kenneth","Dorothy","Kevin","Carol","Brian","Amanda","George","Melissa","Edward","Deborah"]
LAST_NAMES = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Rodriguez","Martinez",
              "Hernandez","Lopez","Gonzalez","Wilson","Anderson","Thomas","Taylor","Moore","Jackson","Martin",
              "Lee","Perez","Thompson","White","Harris","Sanchez","Clark","Ramirez","Lewis","Robinson"]
DEPARTMENTS = ["Cardiology","Neurology","Orthopedics","Pediatrics","Emergency","Oncology","Radiology",
               "Gastroenterology","Nephrology","Pulmonology","ENT","Dermatology","Psychiatry",
               "Obstetrics","Urology","Endocrinology","Rheumatology","Ophthalmology","GeneralSurgery","Anesthesiology"]
ROOM_TYPES = ["General","ICU","Private","Semi-Private"]
APPOINTMENT_STATUS = ["Scheduled","Completed","No-show","Cancelled"]
PAYMENT_METHODS = ["Cash","Credit Card","Insurance","Online Wallet"]
BLOOD_GROUPS = ["A+","A-","B+","B-","AB+","AB-","O+","O-"]
TREATMENT_OUTCOMES = ["Recovered","Improved","No Change","Deceased"]

# small generator to create deterministic pool items for diagnoses/procedures/medications/insurers/tests
def pool_item(prefix, i):
    return f"{prefix}_{i:04d}"

DIAGNOSES = [pool_item("DIAG", i+1) for i in range(NUM_DIAGNOSES)]
PROCEDURES = [pool_item("PROC", i+1) for i in range(NUM_PROCEDURES)]
PROCEDURE_CODES = [f"CPT{10000 + i}" for i in range(NUM_PROCEDURES)]
MEDICATIONS = [pool_item("MED", i+1) for i in range(NUM_MEDICATIONS)]
INSURERS = [f"Insurer_{i+1}" for i in range(NUM_INSURERS)]
TEST_TYPES = [f"Test_{i+1}" for i in range(NUM_TEST_TYPES)]

# ---------- Helper generation functions ----------
def deterministic_rng_from_id(base_seed, id_value):
    """Return a Random seeded deterministically by base_seed and id_value."""
    return random.Random(base_seed ^ (id_value * 9781))

def gen_patient(patient_id):
    rng = deterministic_rng_from_id(1000003, patient_id)
    first = FIRST_NAMES[rng.randrange(len(FIRST_NAMES))]
    last = LAST_NAMES[rng.randrange(len(LAST_NAMES))]
    gender = rng.choice(['M','F','Other'])
    age = rng.randint(0, 95)
    year = end_date.year - age
    month = rng.randint(1, 12)
    day = rng.randint(1, 28)
    dob = dt.date(year, month, day).isoformat()
    blood = rng.choice(BLOOD_GROUPS)
    # deterministic phone
    phone = str(6000000000 + (patient_id % 4000000000))
    return {
        "Patient_FirstName": first,
        "Patient_LastName": last,
        "Patient_Gender": gender,
        "Patient_DOB": dob,
        "Patient_Age": age,
        "Patient_BloodGroup": blood,
        "Patient_Phone": phone
    }

def gen_doctor(doctor_id):
    rng = deterministic_rng_from_id(2000003, doctor_id)
    first = FIRST_NAMES[rng.randrange(len(FIRST_NAMES))]
    last = LAST_NAMES[rng.randrange(len(LAST_NAMES))]
    specialty = DEPARTMENTS[doctor_id % len(DEPARTMENTS)]
    return {
        "Doctor_FirstName": first,
        "Doctor_LastName": last,
        "Doctor_Specialty": specialty
    }

def random_date_between(rng, start, end):
    days = (end - start).days
    return (start + dt.timedelta(days=rng.randint(0, days))).isoformat()

# --------------------------
# Column order for CSV
# --------------------------
COLUMNS = [
    "Encounter_ID",
    # patient
    "Patient_ID","Patient_FirstName","Patient_LastName","Patient_Gender","Patient_DOB","Patient_Age","Patient_BloodGroup","Patient_Phone",
    # doctor & department & diagnosis
    "Doctor_ID","Doctor_FirstName","Doctor_LastName","Doctor_Specialty","Department_ID","Department_Name",
    "Diagnosis_ID","Diagnosis_Code","Diagnosis_Name","Severity_Level",
    # admission / room
    "Admission_ID","Admission_Date","Discharge_Date","Length_of_Stay","Room_ID","Room_Number","Room_Type",
    # appointment
    "Appointment_ID","Appointment_Date","Appointment_Status","Appointment_Duration_Minutes",
    # procedure / treatment / medication
    "Procedure_ID","Procedure_Code","Procedure_Name","Procedure_Type",
    "Treatment_ID","Medication_ID","Medication_Name","Dosage","Quantity_Used","Treatment_Outcome",
    # lab tests
    "LabTest_ID","Test_Date","Test_Type_ID","Test_Name","Test_Result","Result_Value","Result_Unit",
    # billing
    "Bill_ID","Bill_Date","Total_Charges","Insurance_Provider_ID","Insurance_Provider_Name","Payment_Method_ID","Payment_Method_Name","Discount_Amount","Tax_Amount","Insurance_Amount","Final_Amount","Payment_Status",
    # misc flags
    "Readmission_Flag","Mortality_Flag"
]

# --------------------------
# Main generation (streaming)
# --------------------------
def generate():
    # ensure output path
    if os.path.exists(OUTPUT_CSV):
        print(f"Output file {OUTPUT_CSV} exists — it will be overwritten.")
        os.remove(OUTPUT_CSV)

    # counters
    encounter_counter = 1
    admission_counter = 1
    appointment_counter = 1
    treatment_counter = 1
    procedure_counter = 1
    labtest_counter = 1
    bill_counter = 1

    # open CSV and write header
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(COLUMNS)

        # iterate in chunks
        chunks = ceil(TOTAL_ROWS / CHUNK_SIZE)
        global_row_index = 0
        for chunk_idx in range(chunks):
            rows = []
            start_idx = chunk_idx * CHUNK_SIZE
            end_idx = min(TOTAL_ROWS, (chunk_idx + 1) * CHUNK_SIZE)
            for i in range(start_idx, end_idx):
                # decide patient id:
                if i < UNIQUE_PATIENTS:
                    patient_id = i + 1
                else:
                    patient_id = random.randint(1, UNIQUE_PATIENTS)

                row_rng = random.Random(SEED + i)  # per-row randomness reproducible

                # patient attributes (deterministic from patient_id)
                p = gen_patient(patient_id)

                # doctor
                doctor_id = row_rng.randint(1, NUM_DOCTORS)
                d = gen_doctor(doctor_id)

                dept_id = doctor_id % NUM_DEPARTMENTS + 1
                dept_name = DEPARTMENTS[dept_id % len(DEPARTMENTS)]

                # diagnosis
                diag_id = row_rng.randint(1, NUM_DIAGNOSES)
                diag_code = f"ICD{1000 + (diag_id % 9000)}"
                diag_name = DIAGNOSES[(diag_id - 1) % len(DIAGNOSES)]
                severity = row_rng.choice(["Mild","Moderate","Severe","Critical"])

                # admission & room
                admission_id = f"A{admission_counter:07d}"
                admission_counter += 1
                admission_date = random_date_between(row_rng, start_date, end_date)
                # length of stay: many visits are outpatient (0), some 1-14
                los = 0 if row_rng.random() < 0.6 else row_rng.randint(1, 14)
                discharge_date = (dt.date.fromisoformat(admission_date) + dt.timedelta(days=los)).isoformat() if los > 0 else ""
                room_id = row_rng.randint(1, 5000)
                room_number = f"{row_rng.randint(1,50)}{chr(65 + row_rng.randint(0,5))}"
                room_type = row_rng.choice(ROOM_TYPES)

                # appointment (some visits linked to appointments)
                appointment_id = f"AP{appointment_counter:08d}"
                appointment_counter += 1
                appointment_date = (dt.date.fromisoformat(admission_date) - dt.timedelta(days=row_rng.randint(0, 30))).isoformat() if row_rng.random() < 0.7 else ""
                appointment_status = row_rng.choice(APPOINTMENT_STATUS)
                appointment_duration = row_rng.randint(10, 90)

                # procedure / treatment
                has_procedure = row_rng.random() < 0.35
                if has_procedure:
                    proc_idx = row_rng.randint(1, NUM_PROCEDURES) - 1
                    procedure_id = proc_idx + 1
                    procedure_code = PROCEDURE_CODES[proc_idx]
                    procedure_name = PROCEDURES[proc_idx]
                    procedure_type = row_rng.choice(["Surgical","Diagnostic","Therapeutic"])
                    treatment_id = f"T{treatment_counter:08d}"
                    treatment_counter += 1
                    # medication
                    med_idx = row_rng.randint(1, NUM_MEDICATIONS) - 1
                    medication_id = med_idx + 1
                    medication_name = MEDICATIONS[med_idx]
                    dosage = f"{row_rng.choice([50,100,250,500])} mg"
                    quantity_used = row_rng.randint(1, 10)
                    treatment_outcome = row_rng.choice(TREATMENT_OUTCOMES)
                else:
                    procedure_id = ""
                    procedure_code = ""
                    procedure_name = ""
                    procedure_type = ""
                    treatment_id = ""
                    medication_id = ""
                    medication_name = ""
                    dosage = ""
                    quantity_used = ""
                    treatment_outcome = ""

                # lab tests
                has_test = row_rng.random() < 0.35
                if has_test:
                    labtest_id = f"L{labtest_counter:09d}"
                    labtest_counter += 1
                    test_date = random_date_between(row_rng, dt.date.fromisoformat(admission_date), end_date)
                    test_type_idx = row_rng.randint(1, NUM_TEST_TYPES) - 1
                    test_type_id = test_type_idx + 1
                    test_name = TEST_TYPES[test_type_idx]
                    # simple result types and value
                    test_result = row_rng.choice(["Normal","Abnormal","Positive","Negative","Critical"])
                    result_value = round(row_rng.uniform(0.1, 250.0), 2)
                    result_unit = row_rng.choice(["mg/dL","cells/mcL","IU/L","%","units"])
                else:
                    labtest_id = ""
                    test_date = ""
                    test_type_id = ""
                    test_name = ""
                    test_result = ""
                    result_value = ""
                    result_unit = ""

                # billing
                bill_id = f"B{bill_counter:09d}"
                bill_counter += 1
                bill_date = (dt.date.fromisoformat(admission_date) + dt.timedelta(days=max(0, row_rng.randint(0, 7)))).isoformat()
                # compute charges
                base_charge = row_rng.randint(300, 15000)
                proc_cost = row_rng.randint(500, 15000) if has_procedure else 0
                lab_cost = row_rng.randint(50, 5000) if has_test else 0
                total_charges = base_charge + proc_cost + lab_cost
                discount_pct = row_rng.choice([0.0, 0.05, 0.1, 0.15])
                discount_amount = round(total_charges * discount_pct, 2)
                taxable = total_charges - discount_amount
                tax_amount = round(taxable * 0.12, 2)  # 12% tax simply
                # insurance
                insurer_idx = row_rng.randint(1, NUM_INSURERS) - 1
                insurance_provider_id = insurer_idx + 1
                insurance_provider_name = INSURERS[insurer_idx]
                # insurance covers some % depending on insurer (deterministic by id)
                ins_rng = deterministic_rng_from_id(3000007, insurance_provider_id)
                insurance_cover_pct = ins_rng.choice([0.0, 0.5, 0.7, 0.9])
                insurance_amount = round(taxable * insurance_cover_pct, 2)
                final_amount = round(taxable - insurance_amount + tax_amount, 2)
                payment_method_id = row_rng.randint(1, len(PAYMENT_METHODS))
                payment_method_name = PAYMENT_METHODS[payment_method_id - 1]
                # payment status: if final_amount == 0 -> Paid
                if final_amount <= 0:
                    payment_status = "Paid"
                else:
                    payment_status = row_rng.choice(["Paid","Pending","Partially Paid"])

                # flags
                readmission_flag = 1 if row_rng.random() < 0.03 else 0
                mortality_flag = 1 if row_rng.random() < 0.002 else 0

                # build CSV row in order
                row = [
                    encounter_counter,
                    # patient
                    patient_id, p["Patient_FirstName"], p["Patient_LastName"], p["Patient_Gender"], p["Patient_DOB"], p["Patient_Age"], p["Patient_BloodGroup"], p["Patient_Phone"],
                    # doctor / dept / diag
                    doctor_id, d["Doctor_FirstName"], d["Doctor_LastName"], d["Doctor_Specialty"], dept_id, dept_name,
                    diag_id, diag_code, diag_name, severity,
                    # admission/room
                    admission_id, admission_date, discharge_date, los, room_id, room_number, room_type,
                    # appointment
                    appointment_id, appointment_date, appointment_status, appointment_duration,
                    # procedure/treatment/med
                    procedure_id, procedure_code, procedure_name, procedure_type,
                    treatment_id, medication_id, medication_name, dosage, quantity_used, treatment_outcome,
                    # lab tests
                    labtest_id, test_date, test_type_id, test_name, test_result, result_value, result_unit,
                    # billing
                    bill_id, bill_date, total_charges, insurance_provider_id, insurance_provider_name, payment_method_id, payment_method_name, discount_amount, tax_amount, insurance_amount, final_amount, payment_status,
                    # misc flags
                    readmission_flag, mortality_flag
                ]

                rows.append(row)
                encounter_counter += 1
                global_row_index += 1

            # write chunk to disk
            writer.writerows(rows)
            print(f"Chunk {chunk_idx+1}/{chunks} written. Total rows so far: {global_row_index}")

    print(f"Completed. Output file: {OUTPUT_CSV}")

if __name__ == "__main__":
    generate()
