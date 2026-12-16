from concurrent.futures import ThreadPoolExecutor
import time
import json

import httpx

from .models import Settings, db
from .config import config
from .logging import logger
from .coin import Coin, get_all_accounts


def log_loop(last_checked_block, check_interval):
    from .tasks import drain_account
    from app import create_app
    app = create_app()
    app.app_context().push()

    coin = Coin("SOL")

    while True:       
        last_block = coin.get_scanner_slot()
        if last_checked_block == '' or last_checked_block is None:
            last_checked_block = last_block	
        # avoid too big block range
        if int(last_block) - int(last_checked_block) > 10000:
            last_block = int(last_checked_block) + 10000
        blocks_list = coin.get_blocks(last_checked_block, last_block)
        our_addresses = set(get_all_accounts()) 
        if last_checked_block > last_block:
            logger.exception(f'Last checked block {last_checked_block} is bigger than last block {last_block} in blockchain')
        elif len(blocks_list) > int(config['EVENTS_MIN_DIFF_TO_RUN_PARALLEL']):
            def check_in_parallel(block):
                try:
                    buf = coin.get_block_for_scan(block)
                except Exception as e:
                    _tag_failed_slot(e, block)
                    raise
                for transaction in buf.transactions:
                    symbols = []
                    # Full account list (static + lookup-table accounts), aligned with pre/postBalances
                    account_keys = [key.pubkey for key in transaction.transaction.account_keys]
                    for address in account_keys:
                        if str(address) in our_addresses:
                            logger.warning("Found related transaction")
                            transaction_json = json.loads(transaction.to_json())
                            logger.warning(transaction_json) 
                            # check if amount of transactions is 0, if yes the do not notify about this trx
                            pre_coin_balances =  transaction_json["meta"]["preBalances"]
                            post_coin_balances =  transaction_json["meta"]["postBalances"]
                            diff_balances = []
                            for i in range(len(pre_coin_balances)):
                                diff_balances.append(int(post_coin_balances[i]) - int(pre_coin_balances[i]))
                            for i in range(len(account_keys)):
                                if address == account_keys[i]:
                                    logger.warning(f"Address {address} in address_keys")
                                    if diff_balances[i] > 0 or diff_balances[i] < 0:
                                        logger.warning(f"Balance difference is not zero: {diff_balances[i]} notify")
                                        symbols.append("SOL")
                                        if diff_balances[i] > 0:
                                            drain_account.delay('SOL', str(address))
                                    else:
                                        logger.warning(f"Balance difference is {diff_balances[i]} skip it")
                    for balance in transaction.meta.post_token_balances:
                        if str(balance.owner) in our_addresses:
                            logger.warning("Found related transaction")
                            transaction_json = json.loads(transaction.to_json())
                            logger.warning(transaction_json) 
                            pre_token_balances =  transaction_json["meta"]["preTokenBalances"]
                            post_token_balances =  transaction_json["meta"]["postTokenBalances"]
                            if len(post_token_balances) != 0 or len(pre_token_balances) != 0:
                                token_dict = coin.get_all_token_dict()
                                for balance in post_token_balances:
                                    if (balance['owner'] in our_addresses and 
                                        balance["mint"] in token_dict.keys()):
                                        symbols.append(token_dict[balance["mint"]])
                                        drain_account.delay(token_dict[balance["mint"]], balance['owner'])
                    symbols_set = set(symbols)
                    for symbol in symbols_set:
                        coin.walletnotify_shkeeper(symbol, transaction_json['transaction']['signatures'][0])
                return 1
            with ThreadPoolExecutor(max_workers=config['EVENTS_MAX_THREADS_NUMBER']) as executor:
                try:
                    for j in range((len(blocks_list) - 1) // int(config['EVENTS_MAX_THREADS_NUMBER'])):
                        blocks = []
                        for i in range(int(config['EVENTS_MAX_THREADS_NUMBER'])):
                            blocks.append(blocks_list[1 + i + (j * int(config['EVENTS_MAX_THREADS_NUMBER']))])
                        start_time = time.time()
                        logger.warning(f'Working on {blocks[0]} - {blocks[-1]}')
                        results = list(executor.map(check_in_parallel, blocks))
                        logger.warning(f'Block chunk {blocks[0]} - {blocks[-1]} processed for {time.time() - start_time} seconds')
                        if results and all(results):
                            last_checked_block = blocks[-1] #last_checked_block = blocks[-1]
                            pd = Settings.query.filter_by(name = "last_block").first()
                            pd.value = last_checked_block
                            with app.app_context():
                                db.session.add(pd)
                                db.session.commit()
                                db.session.close()
                        else:
                            logger.warning(f"Some blocks failed, retrying chunk {blocks[0]} - {blocks[-1]}")
                except Exception as e:
                    raise e
                    sleep_sec = 6
                    logger.warning(f"Exception in main block scanner loop: {e}")
                    logger.warning(f"Waiting {sleep_sec} seconds before retry.")
                    time.sleep(sleep_sec)
        else:
            logger.warning("Waiting for a new slots")
            time.sleep(check_interval)


def events_listener():

    from app import create_app

    app = create_app()
    app.app_context().push()
    coin_inst = Coin("SOL")
    if (not Settings.query.filter_by(name = "last_block").first()) and (config['LAST_BLOCK_LOCKED'].lower() != 'true'):
        logger.warning("Changing last_block to a last block on a fullnode, because cannot get it in DB")
        with app.app_context():
            db.session.add(Settings(name = "last_block", 
                                    value = coin_inst.get_scanner_slot()))
            db.session.commit()
            db.session.close() 
            db.session.remove()
            db.engine.dispose()
    
    while True:
        try:
            pd = Settings.query.filter_by(name = "last_block").first()
            last_checked_block = int(pd.value)
            log_loop(last_checked_block, int(config["CHECK_NEW_BLOCK_EVERY_SECONDS"]))
        except BaseException as e:
            if _is_connection_error(e):
                # Provider/network problem: retrying helps once the RPC is back. Probe cheaply and
                # resume as soon as it answers. The failed chunk is retried, never skipped.
                _wait_for_rpc_recovery(coin_inst, e)
            else:
                # Data/unexpected error (e.g. solders.SerdeJSONError): the same block fails the same
                # way every time, so don't hammer the RPC. Halt on this chunk and retry slowly.
                sleep_sec = 60
                logger.exception(f"Exception in main block scanner loop: {e}")
                logger.warning(f"Waiting {sleep_sec} seconds before retry.")
                time.sleep(sleep_sec)


def _tag_failed_slot(exc, slot):
    """Remember which slot failed so the recovery probe can re-request exactly that block."""
    try:
        exc.scanner_slot = slot
    except Exception:
        pass  # some extension-module exceptions don't accept attributes


def _exception_chain(exc):
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        yield exc
        exc = exc.__cause__ or exc.__context__


def _is_connection_error(exc):
    """True for failures that are about reaching the RPC, not about the data it returned:
    connect/TLS/read errors and timeouts, HTTP 429 (rate limit) and HTTP 5xx."""
    for e in _exception_chain(exc):
        if isinstance(e, httpx.TransportError):
            return True
        if isinstance(e, httpx.HTTPStatusError):
            status = e.response.status_code
            return status == 429 or status >= 500
    return False


def _describe(exc):
    root = list(_exception_chain(exc))[-1]
    return f"{type(root).__name__}: {str(root)[:200]}"


def _retry_after_seconds(exc):
    """Seconds from a 429/503 Retry-After header, if the provider sent one."""
    for e in _exception_chain(exc):
        if isinstance(e, httpx.HTTPStatusError):
            try:
                return float(e.response.headers.get('Retry-After'))
            except (TypeError, ValueError):
                return None
    return None


def _wait_for_rpc_recovery(coin, exc):
    """Probe the scanner RPC with one request at a time, backing off exponentially
    (RPC_RECOVERY_PROBE_MIN_SECONDS doubling up to RPC_RECOVERY_PROBE_MAX_SECONDS),
    until it answers again. A provider Retry-After header is honoured (up to the max).

    Probes with the block that failed (if known) so recovery means the failing request works,
    not just that the node is reachable. Returns when the probe succeeds or hits a
    non-connection error (the main loop then handles that as usual)."""
    min_delay = config['RPC_RECOVERY_PROBE_MIN_SECONDS']
    max_delay = config['RPC_RECOVERY_PROBE_MAX_SECONDS']
    slot = getattr(exc, 'scanner_slot', None)
    target = f"getBlock({slot})" if slot is not None else "getSlot"
    logger.warning(f"Scanner RPC connection problem ({_describe(exc)}). Scanner halted on current chunk; "
                   f"probing with 1 {target} request, backoff {min_delay:g}s -> {max_delay:g}s.")
    started = time.time()
    last_report = started
    probes = 0
    delay = min_delay
    last_exc = exc
    while True:
        retry_after = _retry_after_seconds(last_exc)
        wait = min(max(delay, retry_after or 0), max_delay)
        time.sleep(wait)
        probes += 1
        try:
            if slot is not None:
                coin.get_block_for_scan(slot)
            else:
                coin.get_scanner_slot()
        except Exception as probe_exc:
            if not _is_connection_error(probe_exc):
                logger.warning(f"Recovery probe got a non-connection error ({_describe(probe_exc)}); "
                               f"handing back to the main loop.")
                return
            last_exc = probe_exc
            delay = min(delay * 2, max_delay)
            if time.time() - last_report >= 60:
                last_report = time.time()
                logger.warning(f"Scanner RPC still unavailable after {time.time() - started:.0f}s "
                               f"({probes} probes, next in {delay:g}s): {_describe(probe_exc)}")
            continue
        logger.warning(f"Scanner RPC recovered after {time.time() - started:.1f}s ({probes} probes); "
                       f"resuming from the failed chunk.")
        return


