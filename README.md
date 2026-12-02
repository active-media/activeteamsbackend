# activeteamsbackend

# ActiveTeams Backend

This is a FastAPI backend server for the ActiveTeams site.  
It integrates with:

- Firebase Authentication (via Firebase Admin SDK)
- MongoDB (using Motor async driver)
- AWS (via boto3, e.g., S3)
- FastAPI for API routing

---

## Setup Instructions

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd activeteamsbackend
````

### 2. Create and Activate Virtual Environment

```bash
python3 -m venv venv
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Create `.env` File

```env
MONGO_URI=mongodb+srv://activeteams:helloactiveteams@active-teams.ykghvqr.mongodb.net/
AWS_REGION=your-region
AWS_ACCESS_KEY=your-access-key
AWS_SECRET_KEY=your-secret-key
```

> Make sure to **never commit** your `.env` file or Firebase service key!

### 5. Add Firebase Admin Credentials

Place your downloaded Firebase Admin SDK file (from your Firebase console) in the root of this project:

```
firebaseServiceAccountKey.json
```

> Add it to `.gitignore` for safety.

### Scheduled report delivery

Scheduled reports are uploaded to the public Supabase Storage bucket
`scheduled_reports` and delivered as links through EmailJS. Anyone with a report
URL can access that file. After the next report is successfully emailed, the
backend attempts to delete the previous file; deletion failures are logged and
do not fail delivery. Apply
[`migrations/002_scheduled_reports.sql`](migrations/002_scheduled_reports.sql)
in the Supabase SQL Editor to add `report_schedules.report_link` and create the
bucket.

Configure these variables in the backend `.env` file and in the deployment
environment:

```env
EMAILJS_SERVICE_ID=your_emailjs_service_id
EMAILJS_TEMPLATE_ID=your_emailjs_template_id
EMAILJS_PUBLIC_KEY=your_emailjs_public_key
# Optional, if required by your EmailJS account:
EMAILJS_PRIVATE_KEY=your_emailjs_private_key
```

In EmailJS, create a template using
[`email_templates/scheduled_report.html`](email_templates/scheduled_report.html).
Set the template's **To Email** field to `{{to_email}}`; the backend supplies
`to_email` and `report_link` as template parameters. Keep the link-expiry notice
in the template so recipients know that the prior link is expected to stop
working after the next report is sent. EmailJS requests are throttled to one per
second per backend process; deployments with multiple workers or instances may
need a shared rate limiter to enforce an account-wide limit. Gmail settings are
still required only for password-reset emails.

---

## Run the Server

```bash
uvicorn main:app --reload
```

* Visit: [http://127.0.0.1:8000](http://127.0.0.1:8000)
* Docs: [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)

---

## 🔐 Authenticated Route Example

To test protected Firebase-authenticated routes, send a `GET` request to:

```
GET /protected
```

With a valid Firebase ID token in the `Authorization` header:

```
Authorization: Bearer <ID_TOKEN>
```

---

## 🗂 Tech Stack

* [FastAPI](https://fastapi.tiangolo.com/)
* [MongoDB + Motor](https://motor.readthedocs.io/)
* [Firebase Admin SDK](https://firebase.google.com/docs/admin/setup)
* [AWS SDK for Python (Boto3)](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html)

```

---# Active-teams-backend
