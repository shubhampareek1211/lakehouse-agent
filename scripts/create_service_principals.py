"""Create the two Databricks-managed service principals and an OAuth secret for each (plan step 0.5).

  uv run scripts/create_service_principals.py

agent-sp     -> DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET   (the app's identity)
promoter-sp  -> PROMOTER_CLIENT_ID / PROMOTER_CLIENT_SECRET       (agent/promote.py only)

Secrets are written straight into .env and never printed. A principal that already has a client id in .env is
skipped, so re-running never rotates a working secret.
"""
import re

from databricks.sdk.service.iam import ComplexValue

from admin import admin_client, config

ENV = config.ROOT / ".env"
SPS = {"agent-sp": ("DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET"),
       "promoter-sp": ("PROMOTER_CLIENT_ID", "PROMOTER_CLIENT_SECRET")}


def set_env(key: str, value: str) -> None:
    text = ENV.read_text()
    line = f"{key}={value}"
    text = re.sub(rf"^{key}=.*$", line, text, flags=re.M) if re.search(rf"^{key}=", text, re.M) \
        else text.rstrip("\n") + f"\n{line}\n"
    ENV.write_text(text)


def env_has(key: str) -> bool:
    return bool(re.search(rf"^{key}=\S+", ENV.read_text(), re.M))


def main() -> None:
    w = admin_client()
    for name, (id_key, secret_key) in SPS.items():
        if env_has(id_key) and env_has(secret_key):
            print(f"{name}: already in .env, skipped")
            continue
        found = list(w.service_principals.list(filter=f'displayName eq "{name}"'))
        sp = found[0] if found else w.service_principals.create(
            display_name=name, active=True,
            entitlements=[ComplexValue(value="workspace-access"), ComplexValue(value="databricks-sql-access")])
        secret = w.service_principal_secrets_proxy.create(service_principal_id=sp.id)
        set_env(id_key, sp.application_id)
        set_env(secret_key, secret.secret)
        print(f"{name}: {'existing' if found else 'created'} (application_id {sp.application_id}); "
              f"secret written to .env")


if __name__ == "__main__" and not __import__("sys").argv[1:]:
    main()


def grant_sp_user_role() -> None:
    """Give the admin running setup the servicePrincipal.user role on both SPs, which Databricks requires
    before a pipeline's run_as can be set to that SP. Existing grant rules are kept."""
    from databricks.sdk.service.iam import GrantRule, RuleSetUpdateRequest
    w = admin_client()
    me = f"users/{w.current_user.me().user_name}"
    account = w.config.account_id
    for name in SPS:
        sp = list(w.service_principals.list(filter=f'displayName eq "{name}"'))[0]
        rs_name = f"accounts/{account}/servicePrincipals/{sp.application_id}/ruleSets/default"
        rs = w.account_access_control_proxy.get_rule_set(name=rs_name, etag="")
        rules = list(rs.grant_rules or [])
        role = "roles/servicePrincipal.user"
        rule = next((r for r in rules if r.role == role), None)
        if rule and me in (rule.principals or []):
            print(f"{name}: {me} already has {role}")
            continue
        if rule:
            rule.principals = list(rule.principals or []) + [me]
        else:
            rules.append(GrantRule(role=role, principals=[me]))
        w.account_access_control_proxy.update_rule_set(
            name=rs_name, rule_set=RuleSetUpdateRequest(name=rs_name, etag=rs.etag, grant_rules=rules))
        print(f"{name}: granted {role} to {me}")


if __name__ == "__main__" and __import__("sys").argv[1:] == ["--grant-user-role"]:
    grant_sp_user_role()
