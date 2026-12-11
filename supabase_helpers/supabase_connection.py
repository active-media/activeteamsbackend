import os
from supabase import create_client, Client
from dotenv import load_dotenv

load_dotenv()

load_dotenv()

SUPABASE_SERVICE_KEY = (
    os.getenv('SUPABASE_SERVICE_ROLE_KEY')
    or os.getenv('SUPABASE_SECRET_KEY')
    or os.getenv('SUPABASE_SERVICE_KEY')
)
if not SUPABASE_SERVICE_KEY and (os.getenv('SUPABASE_KEY') or '').startswith('sb_secret_'):
    SUPABASE_SERVICE_KEY = os.getenv('SUPABASE_KEY')

print("========== SUPABASE DEBUG ==========")
print("SUPABASE URL:", os.getenv("SUPABASE_URL"))
print("SUPABASE ANON KEY LOADED:", bool(os.getenv("SUPABASE_KEY")))
print("SUPABASE SERVICE KEY LOADED:", bool(SUPABASE_SERVICE_KEY))
print("=====================================")

SUPABASE_URL = os.getenv('SUPABASE_URL') or os.getenv('VITE_SUPABASE_URL')
SUPABASE_KEY = (
    os.getenv('SUPABASE_KEY')
    or os.getenv('SUPABASE_ANON_KEY')
    or os.getenv('VITE_SUPABASE_ANON_KEY')
)


if not SUPABASE_URL or not SUPABASE_KEY:
    raise ValueError('SUPABASE_URL and SUPABASE_KEY must be set in environment')

# Anon client — for normal queries (RLS applies)
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

<<<<<<< HEAD
# Separate anon client for auth flows (sign-in / refresh). Do NOT reuse the shared
# `supabase` client for auth flows because sign_in/refresh mutates session state.
supabase_auth: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

=======
>>>>>>> master
# Service role client — bypasses RLS, used for admin operations and auth validation
supabase_admin: Client = create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY or SUPABASE_KEY)