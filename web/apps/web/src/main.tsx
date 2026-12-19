import { StrictMode, Suspense, lazy } from 'react'
import { createRoot } from 'react-dom/client'
import { BrowserRouter, Routes, Route, Navigate } from 'react-router'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import './app.css'
import { AuthGuard } from '@/components/auth-guard'
import { AppLayout } from '@/routes/layout'
import { LoginPage } from '@/routes/login'
const personal = import.meta.env.VITE_MARKET_SOURCE === 'postgresql'
const ChatPage = lazy(() => import('@/routes/chat').then(m => ({ default: m.ChatPage })))
const DailyNewsPage = lazy(() => import('@/routes/daily-news').then(m => ({ default: m.DailyNewsPage })))
const MarketBoardPage = lazy(() => import('@/routes/market-board').then(m => ({ default: m.MarketBoardPage })))
const KplDashboardPage = lazy(() => import('@/routes/kpl-dashboard').then(m => ({ default: m.KplDashboardPage })))
import { WyckoffLoading } from '@/components/loading'
import { ErrorBoundary } from '@/components/error-boundary'
import { AppUpdateGate } from '@/components/app-update-gate'
import { PreferencesProvider } from '@/lib/preferences'
import { installCloudflareWebAnalytics } from '@/lib/product-analytics'

installCloudflareWebAnalytics()

// 热更新部署后，旧标签页懒加载旧 hash chunk 可能 404；自动无感刷新一次拉取最新入口。
window.addEventListener('vite:preloadError', (event) => {
  event.preventDefault()
  const key = 'wyckoff.chunk_reload'
  if (sessionStorage.getItem(key) === '1') return
  sessionStorage.setItem(key, '1')
  window.location.reload()
})
window.addEventListener('load', () => sessionStorage.removeItem('wyckoff.chunk_reload'))

// 手机遥控页。独立外壳 —— 不套 AppLayout（那是桌面侧栏布局），也不进 AuthGuard
// 的重定向流程（未登录时它自己显示「需要重新扫码」而不是跳走）。
const RemotePage = lazy(() => import('@/routes/remote').then(m => ({ default: m.RemotePage })))

const PortfolioPage = lazy(() => import('@/routes/portfolio').then(m => ({ default: m.PortfolioPage })))
const ScreenReview = lazy(() => import('@/features/reading-room/screen-review'))
const TrackingPage = lazy(() => import('@/routes/tracking').then(m => ({ default: m.TrackingPage })))
const MartinPage = lazy(() => import('@/routes/martin').then(m => ({ default: m.MartinPage })))
const AttributionPage = lazy(() => import('@/routes/attribution').then(m => ({ default: m.AttributionPage })))
const SettingsPage = lazy(() => import('@/routes/settings').then(m => ({ default: m.SettingsPage })))
const AnalysisPage = lazy(() => import('@/routes/analysis').then(m => ({ default: m.AnalysisPage })))
const StockBattlePage = lazy(() => import('@/routes/stock-battle').then(m => ({ default: m.StockBattlePage })))
const HistoryPage = lazy(() => import('@/routes/history').then(m => ({ default: m.HistoryPage })))
const ExportPage = lazy(() => import('@/routes/export').then(m => ({ default: m.ExportPage })))
const ShadowPage = lazy(() => import('@/routes/shadow').then(m => ({ default: m.ShadowPage })))
const FibonacciPage = lazy(() => import('@/routes/fibonacci').then(m => ({ default: m.FibonacciPage })))

const queryClient = new QueryClient({
  defaultOptions: {
    queries: { staleTime: 30_000, retry: 1 },
  },
})

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <ErrorBoundary>
    <QueryClientProvider client={queryClient}>
      <PreferencesProvider>
        <AppUpdateGate />
        <BrowserRouter>
          <Suspense fallback={<WyckoffLoading />}>
            <Routes>
              <Route path="/login" element={<LoginPage />} />
              <Route path="/m" element={<RemotePage />} />
              {!personal && <Route element={<AppLayout />}>
                <Route path="/fib" element={<FibonacciPage />} />
              </Route>}
              <Route element={<AuthGuard />}>
                <Route element={<AppLayout />}>
                  {personal && <Route path="/fib" element={<FibonacciPage />} />}
                  <Route index element={<Navigate to="/chat" replace />} />
                  <Route path="/chat" element={<ChatPage />} />
                  <Route path="/daily-news" element={<DailyNewsPage />} />
                  <Route path="/market-board" element={<MarketBoardPage />} />
                  <Route path="/kpl-dashboard" element={<KplDashboardPage />} />
                  <Route path="/portfolio" element={<PortfolioPage />} />
                  <Route path="/shadow" element={<ShadowPage />} />
                  <Route path="/tracking" element={personal ? <ScreenReview /> : <TrackingPage />} />
                  <Route path="/martin" element={<MartinPage />} />
                  <Route path="/attribution" element={<AttributionPage />} />
                  <Route path="/analysis" element={<AnalysisPage />} />
                  <Route path="/battle" element={<StockBattlePage />} />
                  <Route path="/history" element={<HistoryPage />} />
                  <Route path="/export" element={<ExportPage />} />
                  <Route path="/membership" element={<Navigate to="/settings" replace />} />
                  <Route path="/settings" element={<SettingsPage />} />
                </Route>
              </Route>
            </Routes>
          </Suspense>
        </BrowserRouter>
      </PreferencesProvider>
    </QueryClientProvider>
    </ErrorBoundary>
  </StrictMode>,
)
