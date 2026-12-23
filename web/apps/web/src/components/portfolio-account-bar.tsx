import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Check, Pencil, Plus, Trash2, Wallet, X } from 'lucide-react'
import { supabase } from '@/lib/supabase'
import {
  createPortfolioAccount,
  deletePortfolioAccount,
  listPortfolioAccounts,
  updatePortfolioAccount,
  type PortfolioAccount,
  type PortfolioCurrency,
} from '@/lib/portfolio-api'

async function getToken(): Promise<string> {
  const { data: { session } } = await supabase.auth.getSession()
  if (!session?.access_token) throw new Error('登录已失效，请重新登录')
  return session.access_token
}

export function PortfolioAccountBar({
  userId,
  activeId,
  onSelect,
}: {
  userId: string
  activeId: string
  onSelect: (id: string) => void
}) {
  const qc = useQueryClient()
  const [creating, setCreating] = useState(false)
  const [newName, setNewName] = useState('')
  const [newCurrency, setNewCurrency] = useState<PortfolioCurrency>('CNY')
  const [editingId, setEditingId] = useState<string | null>(null)
  const [editName, setEditName] = useState('')
  const [err, setErr] = useState('')

  const accountsQuery = useQuery({
    queryKey: ['portfolio-accounts', userId],
    queryFn: async () => listPortfolioAccounts(await getToken()),
    enabled: Boolean(userId),
  })

  const createMut = useMutation({
    mutationFn: async ({ name, currency }: { name: string; currency: PortfolioCurrency }) =>
      createPortfolioAccount(await getToken(), name, currency),
    onSuccess: (acc) => {
      setCreating(false)
      setNewName('')
      setErr('')
      void qc.invalidateQueries({ queryKey: ['portfolio-accounts', userId] })
      onSelect(acc.id)
    },
    onError: (e) => setErr(e instanceof Error ? e.message : '创建失败'),
  })

  const updateMut = useMutation({
    mutationFn: async ({ id, patch }: { id: string; patch: { name?: string; currency?: PortfolioCurrency } }) =>
      updatePortfolioAccount(await getToken(), id, patch),
    onSuccess: () => {
      setEditingId(null)
      setEditName('')
      setErr('')
      void qc.invalidateQueries({ queryKey: ['portfolio-accounts', userId] })
      void qc.invalidateQueries({ queryKey: ['portfolio', userId, activeId] })
    },
    onError: (e) => setErr(e instanceof Error ? e.message : '更新失败'),
  })

  const deleteMut = useMutation({
    mutationFn: async (id: string) => deletePortfolioAccount(await getToken(), id),
    onSuccess: (_, id) => {
      setErr('')
      void qc.invalidateQueries({ queryKey: ['portfolio-accounts', userId] })
      if (activeId === id) onSelect('default')
    },
    onError: (e) => setErr(e instanceof Error ? e.message : '删除失败'),
  })

  const accounts: PortfolioAccount[] = accountsQuery.data ?? [
    { id: 'default', name: '默认账户', currency: 'CNY', free_cash: 0, is_default: true },
  ]
  const current = accounts.find((a) => a.id === activeId) ?? accounts[0]

  const submitCreate = () => {
    const name = newName.trim()
    if (!name) return
    createMut.mutate({ name, currency: newCurrency })
  }

  const submitRename = () => {
    const name = editName.trim()
    if (!editingId || !name) return
    updateMut.mutate({ id: editingId, patch: { name } })
  }

  return (
    <div className="flex flex-col gap-2 rounded-xl border border-border bg-card/40 p-3">
      <div className="flex flex-wrap items-center gap-2">
        <span className="inline-flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
          <Wallet size={13} /> 证券账户：
        </span>
        {accounts.map((acc) => {
          const active = acc.id === activeId
          if (editingId === acc.id) {
            return (
              <span key={acc.id} className="inline-flex items-center gap-1 rounded-lg border border-primary bg-background px-1.5 py-0.5">
                <input
                  value={editName}
                  onChange={(e) => setEditName(e.target.value)}
                  onKeyDown={(e) => { if (e.key === 'Enter') submitRename(); if (e.key === 'Escape') setEditingId(null) }}
                  className="w-24 bg-transparent text-xs outline-none"
                  maxLength={32}
                  autoFocus
                />
                <button type="button" onClick={submitRename} className="text-emerald-600 hover:opacity-80" aria-label="确认重命名"><Check size={12} /></button>
                <button type="button" onClick={() => setEditingId(null)} className="text-muted-foreground hover:text-foreground" aria-label="取消"><X size={12} /></button>
              </span>
            )
          }
          return (
            <button
              key={acc.id}
              type="button"
              onClick={() => onSelect(acc.id)}
              className={`inline-flex items-center gap-1 rounded-lg border px-2.5 py-1 text-xs transition-colors ${
                active
                  ? 'border-primary bg-primary/10 font-semibold text-primary'
                  : 'border-border bg-background text-muted-foreground hover:bg-muted hover:text-foreground'
              }`}
            >
              <span>{acc.name}</span>
              <span className="rounded bg-muted px-1 py-0 text-[10px] font-normal text-muted-foreground">{acc.currency}</span>
            </button>
          )
        })}

        {creating ? (
          <span className="inline-flex items-center gap-1.5 rounded-lg border border-border bg-background px-2 py-0.5">
            <input
              value={newName}
              onChange={(e) => setNewName(e.target.value)}
              onKeyDown={(e) => { if (e.key === 'Enter') submitCreate(); if (e.key === 'Escape') setCreating(false) }}
              placeholder="如：东方财富 / 盈透"
              className="w-28 bg-transparent text-xs outline-none"
              maxLength={32}
              autoFocus
            />
            <select
              value={newCurrency}
              onChange={(e) => setNewCurrency(e.target.value as PortfolioCurrency)}
              className="rounded border border-border bg-background px-1 py-0 text-[11px]"
              aria-label="账户币种"
            >
              <option value="CNY">CNY</option>
              <option value="USD">USD</option>
              <option value="HKD">HKD</option>
            </select>
            <button type="button" onClick={submitCreate} disabled={createMut.isPending} className="text-emerald-600 hover:opacity-80" aria-label="创建"><Check size={12} /></button>
            <button type="button" onClick={() => { setCreating(false); setNewName('') }} className="text-muted-foreground hover:text-foreground" aria-label="取消"><X size={12} /></button>
          </span>
        ) : (
          <button
            type="button"
            onClick={() => setCreating(true)}
            className="inline-flex items-center gap-1 rounded-lg border border-dashed border-border px-2 py-1 text-xs text-muted-foreground hover:border-primary hover:text-primary"
          >
            <Plus size={12} /> 新建账户
          </button>
        )}

        {current && (
          <div className="ml-auto flex items-center gap-1.5 text-xs">
            <select
              value={current.currency}
              onChange={(e) => updateMut.mutate({ id: current.id, patch: { currency: e.target.value as PortfolioCurrency } })}
              disabled={updateMut.isPending}
              className="rounded border border-border bg-background px-1.5 py-0.5 text-[11px]"
              aria-label="切换当前账户币种"
            >
              <option value="CNY">CNY (¥)</option>
              <option value="USD">USD ($)</option>
              <option value="HKD">HKD (HK$)</option>
            </select>
            <button
              type="button"
              onClick={() => { setEditingId(current.id); setEditName(current.name) }}
              className="inline-flex items-center gap-1 rounded border border-border px-2 py-0.5 text-[11px] text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              <Pencil size={11} /> 重命名
            </button>
            {!current.is_default && (
              <button
                type="button"
                onClick={() => {
                  if (window.confirm(`确认删除账户「${current.name}」及其全部持仓记录？`)) {
                    deleteMut.mutate(current.id)
                  }
                }}
                disabled={deleteMut.isPending}
                className="inline-flex items-center gap-1 rounded border border-rose-500/30 px-2 py-0.5 text-[11px] text-rose-600 hover:bg-rose-500/10"
              >
                <Trash2 size={11} /> 删除
              </button>
            )}
          </div>
        )}
      </div>
      {err && <p className="text-xs text-destructive">{err}</p>}
    </div>
  )
}
