"""兼容存量调用方的身份接口。"""

from nexa.x1_governance.identity.passwords import PASSWORD_MAX as PASSWORD_MAX
from nexa.x1_governance.identity.passwords import PASSWORD_MIN as PASSWORD_MIN
from nexa.x1_governance.identity.passwords import PasswordError as PasswordError
from nexa.x1_governance.identity.passwords import hash_password as hash_password
from nexa.x1_governance.identity.passwords import validate_password as validate_password
from nexa.x1_governance.identity.passwords import verify_dummy as verify_dummy
from nexa.x1_governance.identity.passwords import verify_password as verify_password
