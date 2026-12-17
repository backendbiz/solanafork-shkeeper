import decimal
import time
import requests

from celery.utils.log import get_task_logger
import requests as rq

from . import celery
from .config import config
from .models import Accounts, db
from solders.pubkey import Pubkey
from spl.token.instructions import get_associated_token_address
from .coin import Coin, get_all_accounts, token_program_for, to_sol, to_lamports
from .utils import skip_if_running

logger = get_task_logger(__name__)


@celery.task()
def make_multipayout(symbol, payout_list, fee):
    coint_inst = Coin(symbol)
    for transfer in payout_list:
        if not coint_inst.check_address(transfer['dest']):
            raise Exception(f"Bad destination address in {transfer}")
        try:
            transfer['amount'] = decimal.Decimal(transfer['amount'])
        except Exception as e:
            raise Exception(f"Bad amount in {transfer}: {e}")
        if transfer['amount'] <= 0:
            raise Exception(f"Payout amount should be a positive number: {transfer}")
    payout_results = coint_inst.make_multipayout(payout_list, fee)
    post_payout_results.delay(payout_results, symbol)
    return payout_results    


@celery.task()
def post_payout_results(data, symbol):
    while True:
        try:
            return requests.post(
                f'http://{config["SHKEEPER_HOST"]}/api/v1/payoutnotify/{symbol}',
                headers={'X-Shkeeper-Backend-Key': config['SHKEEPER_KEY']},
                json=data,
            )
        except Exception as e:
            logger.exception(f'Shkeeper payout notification failed: {e}')
            time.sleep(10)


@celery.task(bind=True)
@skip_if_running
def refresh_balances(self):
    """Hourly safety net: check SOL and every configured token on every address and queue whatever is left to sweep.

    Balances are read in batches with getMultipleAccounts (owner + its token accounts, up to
    REFRESH_BATCH_SIZE accounts per call) at REFRESH_RPC_CALLS_PER_SECOND, over one reused connection.
    """
    from app import create_app
    app = create_app()
    app.app_context().push()
    started = time.time()
    try:
        inst = Coin("SOL")
        # Read-only lookup: unlike get_fee_deposit_account_address() this never creates the account
        fee_row = Accounts.query.filter_by(type="fee_deposit").first()
        fee_deposit = fee_row.address if fee_row else None
        if not fee_deposit:
            logger.warning("No fee-deposit account yet: updating balances only, no sweeps this run")
        tokens = list(config['TOKENS'][config["CURRENT_SOL_NETWORK"]].keys())
        mints = {t: Pubkey.from_string(config['TOKENS'][config["CURRENT_SOL_NETWORK"]][t]['token_address']) for t in tokens}
        token_fee = inst.get_token_tx_fee_lamports()
        min_sol = to_lamports(config['MIN_TRANSFER_THRESHOLD'])

        wallets = list(dict.fromkeys(get_all_accounts()))
        per_call = max(1, config['REFRESH_BATCH_SIZE'] // (1 + len(tokens)))
        min_interval = 1 / config['REFRESH_RPC_CALLS_PER_SECOND'] if config['REFRESH_RPC_CALLS_PER_SECOND'] > 0 else 0

        sweeps = []  # (task, args, kwargs)
        calls = 0
        last_call = 0
        for start in range(0, len(wallets), per_call):
            chunk = wallets[start:start + per_call]
            keys = []
            for wallet in chunk:
                owner = Pubkey.from_string(wallet)
                keys.append(owner)
                keys.extend(get_associated_token_address(owner, mints[t], token_program_for(t)) for t in tokens)

            wait = min_interval - (time.time() - last_call)
            if wait > 0:
                time.sleep(wait)
            for attempt in range(5):
                try:
                    last_call = time.time()
                    accounts = inst.get_multiple_accounts_parsed(keys)
                    break
                except Exception as e:
                    if attempt == 4:
                        raise
                    logger.warning(f"Balance batch failed ({e}), retrying")
                    time.sleep(2 ** attempt)
            calls += 1

            for i, wallet in enumerate(chunk):
                group = accounts[i * (1 + len(tokens)):(i + 1) * (1 + len(tokens))]
                sol_lamports = group[0]['lamports'] if group[0] else 0
                token_balances = {}
                for t, acc in zip(tokens, group[1:]):
                    if not acc:
                        token_balances[t] = None  # no token account
                        continue
                    try:
                        info = acc['data']['parsed']['info']
                        if (info['mint'] != str(mints[t]) or info['owner'] != wallet
                                or acc['owner'] != str(token_program_for(t))):
                            token_balances[t] = None
                            continue
                        amount = int(info['tokenAmount']['amount'])
                        decimals = int(info['tokenAmount']['decimals'])
                    except (KeyError, TypeError, ValueError):
                        token_balances[t] = None
                        continue
                    token_balances[t] = (amount, decimals, acc['lamports'])

                # Save balances, one address at a time as before
                try:
                    rows = Accounts.query.filter_by(address=wallet).all()
                    for row in rows:
                        if row.crypto == "SOL":
                            row.amount = to_sol(sol_lamports)
                        elif row.crypto in token_balances:
                            tb = token_balances[row.crypto]
                            row.amount = decimal.Decimal(0) if tb is None else decimal.Decimal(tb[0]) / 10 ** tb[1]
                    db.session.commit()
                except Exception as e:
                    db.session.rollback()
                    logger.warning(f"Could not save balances of {wallet}: {e}")

                if not fee_deposit or wallet == fee_deposit:
                    continue
                for t, tb in token_balances.items():
                    if tb is None:
                        continue
                    amount, decimals, rent = tb
                    ui = decimal.Decimal(amount) / 10 ** decimals
                    if ui >= config['MIN_TOKEN_TRANSFER_THRESHOLD']:
                        sweeps.append((drain_account, (t, wallet), {}))
                    elif rent <= token_fee:
                        continue  # closing would not pay for its own fee
                    elif amount > 0 and config['SWEEP_TOKEN_DUST'] and config['CLOSE_TOKEN_ACCOUNT_ON_DRAIN']:
                        sweeps.append((drain_account, (t, wallet), {'allow_dust': True}))
                    elif amount == 0 and config['CLOSE_EMPTY_TOKEN_ACCOUNTS']:
                        sweeps.append((close_token_account, (t, wallet), {}))
                if sol_lamports >= min_sol:
                    sweeps.append((drain_account, ("SOL", wallet), {}))

        # Normal sweeps first, then dust and empty-account clean-up; spread out so they do not flood the RPC
        sweeps.sort(key=lambda s: 0 if not s[2] and s[0] is drain_account else 1)
        queued = sweeps[:config['SWEEPS_PER_RUN_LIMIT']]
        for n, (task, args, kwargs) in enumerate(queued):
            task.apply_async(args=args, kwargs=kwargs, countdown=n * config['SWEEP_SPACING_SECONDS'])
        logger.warning(
            f"Balance refresh: {len(wallets)} addresses in {calls} RPC calls, {time.time() - started:.0f}s; "
            f"queued {len(queued)} sweeps"
            + (f" ({len(sweeps) - len(queued)} left for the next run)" if len(sweeps) > len(queued) else "")
        )
        updated = len(wallets)
    finally:
        db.session.remove()
        db.engine.dispose()
    return updated


@celery.task(bind=True)
@skip_if_running
def drain_account(self, symbol, account, allow_dust=False):
    logger.warning(f"Start draining from account {account} crypto {symbol}")
    inst = Coin(symbol)
    destination = inst.get_fee_deposit_account_address()
    if destination == account:
        logger.warning("Fee-deposit account, skip draining")
        return False
    if allow_dust and symbol == "SOL":
        return False
    results = inst.drain_account(account, destination, allow_dust=allow_dust)
    return results


@celery.task(bind=True)
@skip_if_running
def close_token_account(self, symbol, account):
    """Close an empty token account and return its rent to the fee-deposit account"""
    inst = Coin(symbol)
    if inst.get_fee_deposit_account_address() == account:
        return False
    return inst.close_token_account(account)


@celery.task(bind=True)
@skip_if_running
def create_fee_deposit_account(self):
    logger.warning("Creating fee-deposit account")
    inst = Coin("SOL")
    inst.set_fee_deposit_account()    
    return True
        

@celery.on_after_configure.connect
def setup_periodic_tasks(sender, **kwargs):
    # Update cached account balances
    sender.add_periodic_task(int(config['UPDATE_TOKEN_BALANCES_EVERY_SECONDS']), refresh_balances.s())


