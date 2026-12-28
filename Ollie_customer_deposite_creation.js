/**
 * @NApiVersion 2.x
 * @NScriptType MapReduceScript
 */
define(['N/record', 'N/search'], function(record, search) {

    function getInputData(inputContext) {
        return search.create({
            type: "transaction",
            filters: [
                ["type",            "anyof", "CustInvc"],
                "AND",
                ["mainline",        "is",    "T"],
                "AND",
                ["class",           "anyof", "101"],
                "AND",
                ["amountremaining", "greaterthan", "0"]
            ],
            columns: [
                search.createColumn({ name: "trandate"                     }),
                search.createColumn({ name: "internalid"                   }),
                search.createColumn({ name: "internalid", join: "customer" }),
                search.createColumn({ name: "amountremaining"              })
            ]
        });
    }

    function map(mapContext) {
        var value        = JSON.parse(mapContext.value);
        var invoiceId    = value.id;
        var customerID   = value.values["internalid.customer"].value;
        var tranDate     = value.values["trandate"];
        var amtRemaining = parseFloat(value.values["amountremaining"]) || 0;

        if (!customerID) return;

        mapContext.write({
            key:   customerID,
            value: { invoiceId: invoiceId, tranDate: tranDate, amtRemaining: amtRemaining }
        });
    }

    /**
     * Open customer deposits for this customer, oldest first.
     *  - Standalone deposits (no SO link): ALWAYS included.
     *  - SO-sourced deposits: included only when the source SO is Fully Billed or Closed.
     * SO status is matched on statusref (stable key), not display text.
     */
    function getOpenDeposits(customerID) {
        var raw = [];

        search.create({
            type: "customerdeposit",
            filters: [
                ["customer.internalid", "anyof", customerID], "AND",
                ["mainline", "is", "T"],                       "AND",
                ["amountremaining", "greaterthan", "0"]
            ],
            columns: [
                search.createColumn({ name: "internalid" }),
                search.createColumn({ name: "trandate", sort: search.Sort.ASC }),
                search.createColumn({ name: "amountremaining" }),
                search.createColumn({ name: "salesorder" }),    // SO link on the deposit
                search.createColumn({ name: "createdfrom" })    // fallback SO reference
            ]
        }).run().each(function (r) {
            var soId = r.getValue({ name: "salesorder" }) || r.getValue({ name: "createdfrom" }) || '';
            raw.push({
                id:        r.getValue({ name: "internalid" }),
                remaining: parseFloat(r.getValue({ name: "amountremaining" })) || 0,
                soId:      soId
            });
            return true;
        });

        // Distinct source SOs to resolve
        var soIds = [];
        for (var i = 0; i < raw.length; i++) {
            if (raw[i].soId && soIds.indexOf(raw[i].soId) === -1) soIds.push(raw[i].soId);
        }

        // soId -> boolean (fully billed or closed)
        var soOk = {};
        if (soIds.length) {
            search.create({
                type: "salesorder",
                filters: [["internalid", "anyof", soIds], "AND", ["mainline", "is", "T"]],
                columns: [
                    search.createColumn({ name: "internalid" }),
                    search.createColumn({ name: "statusref" }),  // stable key, not display text
                    search.createColumn({ name: "status"    })   // logged for visibility only
                ]
            }).run().each(function (r) {
                var id  = r.getValue({ name: "internalid" });
                var ref = (r.getValue({ name: "statusref" }) || '').toString().toLowerCase();
                var ok  = (ref === 'fullybilled' || ref === 'closed');
                soOk[id] = ok;
                log.debug({ title: 'SO status',
                            details: 'SO ' + id + ' | statusref=' + ref +
                                     ' | text=' + r.getText({ name: "status" }) + ' | ok=' + ok });
                return true;
            });
        }

        // Build the eligible list
        var deposits = [];
        for (var j = 0; j < raw.length; j++) {
            var dep = raw[j];
            if (!dep.soId) {
                deposits.push(dep);                 // standalone -> ALWAYS include
            } else if (soOk[dep.soId]) {
                deposits.push(dep);                 // SO fully billed or closed -> include
            } else {
                log.audit({ title: 'skip deposit - SO not billed/closed',
                            details: 'Dep ' + dep.id + ' | SO ' + dep.soId });
            }
        }
        return deposits;
    }

    function reduce(reduceContext) {
        var customerID = reduceContext.key;
        var invoices   = [];

        for (var v = 0; v < reduceContext.values.length; v++) {
            invoices.push(JSON.parse(reduceContext.values[v]));
        }
        invoices.sort(function (a, b) { return new Date(a.tranDate) - new Date(b.tranDate); });

        var deposits = getOpenDeposits(customerID);  // SO-filtered, standalone-inclusive, oldest first

        log.debug({ title: 'reduce - customer',
                    details: 'ID: ' + customerID + ' | Invoices: ' + invoices.length +
                             ' | Deposits: ' + deposits.length });

        if (!deposits.length) {
            log.audit({ title: 'reduce - no eligible deposits', details: customerID });
            return;
        }

        for (var i = 0; i < invoices.length; i++) {
            var invoiceId  = invoices[i].invoiceId;
            var invoiceDue = invoices[i].amtRemaining;

            // Walk deposits oldest-first; one invoice can draw from several deposits,
            // one deposit can span several invoices. Stop when the invoice is covered.
            for (var d = 0; d < deposits.length && invoiceDue > 0; d++) {
                var dep = deposits[d];
                if (dep.remaining <= 0) continue;

                try {
                    var depApp = record.transform({
                        fromType:  record.Type.CUSTOMER_DEPOSIT,
                        fromId:    dep.id,
                        toType:    record.Type.DEPOSIT_APPLICATION,
                        isDynamic: true
                    });

                    var line = depApp.findSublistLineWithValue({
                        sublistId: 'apply', fieldId: 'internalid', value: invoiceId
                    });

                    // Deposit can't apply to this invoice; leave it for other invoices.
                    if (line === -1) continue;

                    depApp.selectLine({ sublistId: 'apply', line: line });
                    depApp.setCurrentSublistValue({ sublistId: 'apply', fieldId: 'apply', value: true });

                    // Let NetSuite source the amount (it clamps to the deposit balance),
                    // then read it back instead of setting a partial amount manually.
                    var appliedAmt = parseFloat(
                        depApp.getCurrentSublistValue({ sublistId: 'apply', fieldId: 'amount' })
                    ) || 0;

                    depApp.commitLine({ sublistId: 'apply' });

                    if (appliedAmt <= 0) {
                        log.audit({ title: 'nothing sourced to apply',
                                    details: 'Dep ' + dep.id + ' | Inv ' + invoiceId });
                        continue;
                    }

                    var depAppId = depApp.save({ enableSourcing: true, ignoreMandatoryFields: true });

                    log.audit({ title: 'DepositApplied',
                                details: 'Cust ' + customerID + ' | Dep ' + dep.id + ' | Inv ' + invoiceId +
                                         ' | Amt ' + appliedAmt + ' | DepApp ' + depAppId });

                    dep.remaining -= appliedAmt;
                    invoiceDue    -= appliedAmt;

                } catch (e) {
                    log.error({ title: 'error',
                                details: 'Cust ' + customerID + ' | Dep ' + dep.id + ' | Inv ' + invoiceId +
                                         ' | ' + e.message + ' | ' + e.stack });
                }
            }
        }
    }

    function summarize(summary) {
        log.debug({ title: '** summarize **', details: JSON.stringify(summary) });
        summary.mapSummary.errors.iterator().each(function (key, err) { log.error('MAP ERROR ' + key, err); return true; });
        summary.reduceSummary.errors.iterator().each(function (key, err) { log.error('REDUCE ERROR ' + key, err); return true; });
    }

    return { getInputData: getInputData, map: map, reduce: reduce, summarize: summarize };
});