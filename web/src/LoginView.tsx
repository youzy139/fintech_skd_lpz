import Brand from './Brand'
import Icon from './Icon'
import './identity.css'

type LoginProps = {
  setup: boolean
  busy: boolean
  error: string
  username: string
  password: string
  code: string
  setUsername: (value: string) => void
  setPassword: (value: string) => void
  setCode: (value: string) => void
  onSubmit: (event: React.FormEvent) => void
}

function MarketArtwork() {
  const curve = 'M-5 298 26 266 41 275 55 256 86 287 99 274 121 309 147 300 180 247 191 258 203 247 215 254 231 221 241 227 283 170 308 186 325 175 339 200 359 195 378 221 389 211 408 239 424 224 441 235 461 210 481 212 495 195 516 199 540 150 556 165 582 112 596 129 613 119 643 162 656 159 671 178 690 153 701 163 725 126 740 120 762 78 778 88 801 52 812 62 848 18'
  return <svg className="entry-art" aria-hidden="true" viewBox="0 0 840 440" preserveAspectRatio="none">
    <defs>
      <pattern id="entry-grid" width="60" height="55" patternUnits="userSpaceOnUse">
        <path d="M0 55V0H60" stroke="#8fa7cb" strokeOpacity=".25" fill="none" />
        <circle r="1.6" fill="#b7c8e1" fillOpacity=".5" />
      </pattern>
      <linearGradient id="entry-tint" x2="0" y2="1">
        <stop stopColor="#fe6b6b" stopOpacity=".38" />
        <stop offset=".85" stopColor="#fe6b6b" stopOpacity="0" />
      </linearGradient>
      <linearGradient id="entry-stroke">
        <stop stopColor="#e33438" />
        <stop offset=".74" stopColor="#ff7270" />
        <stop offset="1" stopColor="#ffb194" />
      </linearGradient>
    </defs>
    <path fill="url(#entry-grid)" d="M0 0H840V440H0Z" />
    <g fill="none">
      <path stroke="#779ed1" strokeWidth="2" opacity=".55" d="M-5 326Q64 242 150 283T296 250T436 188T574 210T724 202T850 114" />
      <path stroke="#ebba78" strokeWidth="1.6" opacity=".65" d="M-5 288C132 348 181 296 248 248S371 195 415 209 513 228 580 182 674 152 717 142 794 107 850 73" />
      <path stroke="#ffd9be" strokeDasharray="4 5" opacity=".5" d="M582 50V440M0 112H840" />
    </g>
    <path d={curve + 'V440H-5Z'} fill="url(#entry-tint)" />
    <path d={curve} stroke="url(#entry-stroke)" strokeWidth="3" fill="none" strokeLinejoin="round" />
    <circle cx="582" cy="112" r="18" fill="#ff6868" fillOpacity=".18" stroke="#ff9393" strokeOpacity=".6" />
    <circle cx="582" cy="112" r="6" fill="#ff5656" stroke="#fff" strokeWidth="2" />
  </svg>
}

export default function LoginView({ setup, busy, error, username, password, code, setUsername, setPassword, setCode, onSubmit }: LoginProps) {
  return <main className="entry-page">
    <div className="entry-cover">
      <MarketArtwork />
      <div className="entry-brand"><Brand /></div>
      <div className="entry-caption">
        <p>市场状态研究终端</p>
        <span>多资产分析<i />风险预警<i />历史回放</span>
      </div>
    </div>
    <div className="entry-login">
      <form className="entry-form" onSubmit={onSubmit} aria-busy={busy}>
        <h1>{setup ? '创建首位管理员' : '登录市场工作台'}</h1>
        <p>{setup ? '请使用本机的一次性初始化凭据。' : '请使用管理员分配的账号登录。'}</p>
        {setup && <label>初始化凭据
          <input required autoComplete="off" type="password" placeholder="输入一次性凭据" value={code} onChange={event => setCode(event.target.value)} />
        </label>}
        <label>用户名
          <input required autoComplete="username" maxLength={40} placeholder={setup ? '设置管理员用户名' : '请输入用户名'} value={username} onChange={event => setUsername(event.target.value)} />
        </label>
        <label>密码
          <input required type="password" autoComplete={setup ? 'new-password' : 'current-password'} minLength={setup ? 12 : 1} maxLength={128} placeholder={setup ? '设置至少 12 位密码' : '请输入密码'} value={password} onChange={event => setPassword(event.target.value)} />
        </label>
        {setup && <small>用户名为 3–40 位，可使用字母、数字、点、下划线和短横线。</small>}
        {error && <p className="entry-error" role="alert">{error}</p>}
        <button className="identity-submit" disabled={busy} type="submit">{busy ? '正在验证…' : setup ? '创建并进入' : '登录'}<Icon name="arrow" /></button>
        <small className="entry-disclaimer">仅供历史数据研究，不提供实时行情或买卖指令。</small>
      </form>
    </div>
  </main>
}
