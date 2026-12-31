import React from 'react';
import { createRoot } from 'react-dom/client';
import './style.css';

type Account = { id: string; name: string; currency: string; status: string; balanceMinor: number };
type Transfer = { id: string; journalTransactionId: string; sourceAccountId: string; destinationAccountId: string; amountMinor: number; currency: string; status: string; reversalOfTransferId?: string | null };
type JournalLine = { journalTransactionId: string; type: string; accountId: string; side: string; amountMinor: number; currency: string };
type Reconciliation = { status: string; expectedBalanceMinor: number; actualBalanceMinor: number; differenceMinor: number };
type OutboxEvent = { id: string; eventType: string; aggregateId: string; publishedAt: string | null; attemptCount: number; lastError: string | null };
type ProcessedEvent = { eventId: string; eventType: string; processedAt: string };
type DeadLetter = { id: string; originalTopic: string; errorMessage: string | null; receivedAt: string };
const money = (n: number) => new Intl.NumberFormat('en-CA', { style: 'currency', currency: 'CAD' }).format(n / 100);

function App() {
  const [accounts, setAccounts] = React.useState<Account[]>([]);
  const [activity, setActivity] = React.useState<Transfer[]>([]);
  const [src, setSrc] = React.useState('');
  const [dst, setDst] = React.useState('');
  const [amount, setAmount] = React.useState('');
  const [notice, setNotice] = React.useState('');
  const [busy, setBusy] = React.useState(false);
  const [journals, setJournals] = React.useState<Record<string, JournalLine[]>>({});
  const [reconciliations, setReconciliations] = React.useState<Record<string, Reconciliation>>({});
  const [outbox, setOutbox] = React.useState<OutboxEvent[]>([]);
  const [processed, setProcessed] = React.useState<ProcessedEvent[]>([]);
  const [deadLetters, setDeadLetters] = React.useState<DeadLetter[]>([]);
  const [eventsLoaded, setEventsLoaded] = React.useState(false);

  async function load() {
    try {
      const a: Account[] = await fetch('/api/accounts').then(r => r.json());
      setAccounts(a);
      if (a.length) {
        setSrc(x => x || a[0].id);
        setDst(x => x || a[1]?.id || a[0].id);
        setActivity(await fetch(`/api/accounts/${a[0].id}/transactions`).then(r => r.json()));
      }
    } catch { setNotice('Backend unavailable. Start the API and PostgreSQL to load demo data.'); }
  }
  React.useEffect(() => { void load(); }, []);

  async function transfer(e: React.FormEvent) {
    e.preventDefault(); setNotice(''); setBusy(true);
    try {
      const r = await fetch('/api/transfers', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify({ sourceAccountId: src, destinationAccountId: dst, amountMinor: Math.round(Number(amount) * 100), currency: 'CAD' }) });
      const x = await r.json(); if (!r.ok) throw Error(x.message || x.code);
      setNotice(`Transfer posted · ${x.id}`); setAmount(''); await load();
    } catch (e) { setNotice(e instanceof Error ? e.message : 'Transfer failed'); }
    finally { setBusy(false); }
  }
  async function reverse(t: Transfer) {
    if (!confirm('Post a compensating reversal? The original journal history will remain unchanged.')) return;
    const r = await fetch(`/api/transfers/${t.id}/reverse`, { method: 'POST' }); const x = await r.json();
    setNotice(r.ok ? `Reversal posted · ${x.id}` : x.message || x.code); await load();
  }
  async function inspectJournal(t: Transfer) {
    if (journals[t.id]) { setJournals(({ [t.id]: _, ...rest }) => rest); return; }
    const details = await fetch(`/api/journal-transactions/${t.journalTransactionId}`).then(r => r.json());
    setJournals(old => ({ ...old, [t.id]: details }));
  }
  async function reconcile(a: Account) {
    const r = await fetch(`/api/accounts/${a.id}/reconciliation`, { method: 'POST' }); const result = await r.json();
    if (!r.ok) { setNotice(result.message || 'Reconciliation failed'); return; }
    setReconciliations(old => ({ ...old, [a.id]: result }));
  }
  async function refreshProcessing() {
    try {
      const [o, p, d] = await Promise.all([
        fetch('/api/outbox').then(r => r.json()),
        fetch('/api/events/processed').then(r => r.json()),
        fetch('/api/events/dead-letter').then(r => r.json()),
      ]);
      setOutbox(o); setProcessed(p); setDeadLetters(d); setEventsLoaded(true);
    } catch { setNotice('Could not load event processing status.'); }
  }

  return <main>
    <header><div className="brand">LL</div><div><p className="eyebrow">EDUCATIONAL FINANCIAL SYSTEM</p><h1>LedgerLab</h1></div><span className="pill">DEMO ENVIRONMENT · NO REAL MONEY</span></header>
    <section className="hero"><p className="eyebrow">YOUR LEDGER</p><h2>Account overview</h2><p>Balances are synthetic and derived from the local demonstration ledger.</p></section>
    <section className="cards">{accounts.map(a => <article className="card" key={a.id}><div className="cardtop"><span>{a.name}</span><span className="open">● {a.status}</span></div><h3>{money(a.balanceMinor)}</h3><small>CAD · account {a.id.slice(0, 8)}</small><button className="link reconcile" onClick={() => void reconcile(a)}>Run reconciliation</button>{reconciliations[a.id] && <p className="recon" role="status">{reconciliations[a.id].status} · difference {money(reconciliations[a.id].differenceMinor)}</p>}</article>)}</section>
    <section className="grid">
      <article className="panel"><p className="eyebrow">MOVE BETWEEN DEMO ACCOUNTS</p><h2>New transfer</h2><form onSubmit={transfer}>
        <label>From<select required value={src} onChange={e => setSrc(e.target.value)}>{accounts.map(a => <option key={a.id} value={a.id}>{a.name}</option>)}</select></label>
        <label>To<select required value={dst} onChange={e => setDst(e.target.value)}>{accounts.map(a => <option key={a.id} value={a.id}>{a.name}</option>)}</select></label>
        <label>Amount <small>(CAD)</small><input required min="0.01" step="0.01" type="number" value={amount} onChange={e => setAmount(e.target.value)} placeholder="0.00" /></label>
        <button disabled={busy || !accounts.length || src === dst}>{busy ? 'Posting…' : 'Post transfer →'}</button>{notice && <p className="notice" role="status">{notice}</p>}
      </form></article>
      <article className="panel"><p className="eyebrow">ACTIVITY</p><h2>Recent transfers</h2>{activity.length ? activity.map(t => <React.Fragment key={t.id}><div className="row"><div><b>{t.reversalOfTransferId ? 'Reversal' : 'Transfer'}</b><small>{t.id.slice(0, 8)} · {t.status}</small></div><div className="right"><b>{money(t.amountMinor)}</b><button className="link" onClick={() => void inspectJournal(t)}>Journal</button>{t.status === 'POSTED' && !t.reversalOfTransferId && <button className="link" onClick={() => void reverse(t)}>Reverse</button>}</div></div>{journals[t.id] && <div className="journal">{journals[t.id].map((line, i) => <p key={i}>{line.side} · account {line.accountId.slice(0, 8)} · {money(line.amountMinor)}</p>)}</div>}</React.Fragment>) : <p className="empty">No transfers yet. Make one above to see ledger activity.</p>}</article>
    </section>
    <section className="panel processing"><div className="processing-head"><div><p className="eyebrow">EVENT DELIVERY</p><h2>Outbox & processing</h2></div><button className="secondary" onClick={() => void refreshProcessing()}>{eventsLoaded ? 'Refresh status' : 'Load status'}</button></div>
      {eventsLoaded ? <><p className="processing-summary">{outbox.filter(e => !e.publishedAt).length} pending · {processed.length} processed receipts · {deadLetters.length} dead-lettered</p>
        {outbox.slice(0, 5).map(e => <div className="row" key={e.id}><div><b>{e.eventType}</b><small>{e.id.slice(0, 8)} · attempts {e.attemptCount}</small>{e.lastError && <small className="failure">{e.lastError}</small>}</div><div className="right"><b>{e.publishedAt ? 'Published' : 'Pending'}</b></div></div>)}
        {deadLetters.slice(0, 3).map(e => <div className="dead-letter" key={e.id}><b>Dead letter · {e.originalTopic}</b><small>{e.errorMessage || 'No error details available'}</small></div>)}
      </> : <p className="empty">Load status to inspect outbox attempts, consumer receipts, and dead-letter errors.</p>}
    </section>
    <footer>LedgerLab is an educational simulation. It does not connect to banks or move real money.</footer>
  </main>;
}
createRoot(document.getElementById('root')!).render(<App />);
