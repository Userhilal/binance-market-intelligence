"""Idempotent local admin initialization; no password is printed or reset."""
import os
from superset.app import create_app
app=create_app()
with app.app_context():
    sm=app.appbuilder.sm
    if sm.find_user(username='admin') is None:
        if not sm.add_user('admin','Binance','Admin','admin@localhost',sm.find_role('Admin'),os.environ['SUPERSET_ADMIN_PASSWORD']):
            raise RuntimeError('Local admin creation failed')
print('LOCAL_ADMIN_PRESENT_PASSWORD_NOT_DISPLAYED')
