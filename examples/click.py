"""Create a local CPC campaign, retry one click and check the settled balance."""
import json
import time
from urllib.request import Request, urlopen
from uuid import uuid4


def api(path, **payload):
    data = json.dumps(payload).encode() if payload else None
    request = Request("http://127.0.0.1:18080/api/v1" + path, data=data,
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def main():
    run = uuid4().hex[:12]
    advertiser = api("/advertisers", name=f"shop-{run}", dailyBudgetMicros=10_000_000)
    account = f"/advertisers/{advertiser['id']}"
    api(account + "/fund", accountType="CASH", orderNo=f"pay-{run}", amountMicros=10_000_000)
    campaign = api("/campaigns", advertiserId=advertiser["id"], name=f"cpc-{run}",
                   bidType="CPC", bidPriceMicros=200_000, dailyBudgetMicros=10_000_000, activate=True)

    event = dict(eventId=f"click-{run}", campaignId=campaign["id"], eventType="CLICK")
    print("POST /billing/events", json.dumps(event))
    first = api("/billing/events", **event)
    retry = api("/billing/events", **event)
    print("First request:", first)
    print("Retry:", retry)
    if first["code"] != "ACCEPTED" or retry["code"] != "DUPLICATE":
        raise RuntimeError("Unexpected response for the repeated click")

    # The HTTP response can arrive before the consumer commits the ledger entry.
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        items = api(account + "/ledger")["items"]
        charges = [item for item in items if item["bizType"] == "AD_DEDUCT"]
        if charges:
            print("Ledger:", "http://127.0.0.1:18080/api/v1" + account + "/ledger")
            if (len(charges) != 1 or charges[0]["accountType"] != "CASH"
                    or charges[0]["amountMicros"] != 200_000 or charges[0]["afterMicros"] != 9_800_000):
                raise RuntimeError(f"Unexpected debit: {charges}")
            debit = charges[0]
            print(f"AD_DEDUCT  {debit['amountMicros'] / 1e6:.2f} CNY   CASH  "
                  f"{debit['beforeMicros'] / 1e6:.2f} -> {debit['afterMicros'] / 1e6:.2f} CNY")
            online = api(account + "/accounts")["redisOnlineBalanceMicros"]
            print(f"Redis balance: {online / 1e6:.2f} CNY")
            return
        time.sleep(0.25)
    raise TimeoutError(f"No debit found in {account}/ledger within 30 seconds")


if __name__ == "__main__":
    main()
