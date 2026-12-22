"""Superset access control: a read-only "TaxiViewer" role and a "viewer" user (idempotent).

TaxiViewer = Gamma (view dashboards and charts, no editing, no SQL Lab) + access to the serving
database only. Admins keep full rights; nobody but admins can reach other connections.
"""
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    from superset import db, security_manager as sm
    from superset.models.core import Database

    role = sm.find_role("TaxiViewer") or sm.add_role("TaxiViewer")
    for pv in sm.find_role("Gamma").permissions:
        sm.add_permission_role(role, pv)
    serving = db.session.query(Database).filter_by(database_name="serving").one()
    sm.add_permission_role(role, sm.add_permission_view_menu("database_access", serving.perm))

    user = sm.find_user(username="viewer")
    if user is None:
        sm.add_user("viewer", "Taxi", "Viewer", "viewer@example.com", role,
                    password=os.environ["VIEWER_PASSWORD"])
    elif role not in user.roles:
        user.roles = [role]
        sm.update_user(user)
    db.session.commit()
    print(f"TaxiViewer role: {len(role.permissions)} permissions; user 'viewer' ready")
