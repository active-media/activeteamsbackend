import asyncio
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from fastapi import BackgroundTasks
from fastapi.encoders import jsonable_encoder

import main


def test_cache_people_serializes_objectids_nested_in_lists():
    original_cache = main.people_cache.copy()
    person_id = ObjectId()
    nested_id = ObjectId()
    organization_id = ObjectId()
    main.people_cache.update({
        "data": [{
            "_id": person_id,
            "Organization": "Active Church",
            "nested": {"items": [[nested_id]]},
        }],
        "last_updated": datetime.now(timezone.utc).isoformat(),
        "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
        "is_loading": False,
        "is_valid": True,
    })

    try:
        response = asyncio.run(
            main.get_cached_people(
                BackgroundTasks(),
                current_user={
                    "role": "admin",
                    "Organization": organization_id,
                    "org_id": "active-church",
                },
            )
        )
        encoded = jsonable_encoder(response)
        assert encoded["cached_data"][0]["_id"] == str(person_id)
        assert encoded["cached_data"][0]["nested"]["items"] == [[str(nested_id)]]
        assert encoded["organization"] == str(organization_id)
    finally:
        main.people_cache.clear()
        main.people_cache.update(original_cache)
