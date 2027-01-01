# Accreditation plan for the hosted service

Checked on 30 December 2026. Covers opteryx.app, not the open-source engine. Nothing has been bought,
submitted or changed.

**Decided 30 December 2026:** go ahead with Cyber Essentials at the discounted price, once the gaps are closed.
**Decided 31 December 2026:** the certificate will be in the operator's own name, as a sole trader, not a company's.

This repository is public. Where a gap would help an attacker, this page gives a reference such as **N1** and
the detail is in a private note outside the repository.

## 1. Recommendation

| Order | Scheme | When |
| --- | --- | --- |
| 1 | **Cyber Essentials** | Now. Close the gaps in section 2, then buy. A government fund cuts the price by 75% until the end of March 2027, or until the money runs out |
| 2 | **CSA STAR Level 1** | After Cyber Essentials. The answers are published, so they must be true on the day |
| 3 | **Cyber Essentials Plus** | When a buyer asks for it |
| 4 | **ISO 27001** | When a signed or near-signed deal needs it and covers the cost |
| 5 | **SOC 2** | The same, usually for a US buyer. If a buyer accepts either, compare quotes first |

Two reasons to wait on SOC 2 in particular:

- Its criteria are being rewritten. The proposed 2027 version would apply to engagements beginning on or after
  31 December 2027, with early adoption allowed [S9].
- One person can't provide an independent check on their own work, so both SOC 2 and ISO 27001 mean paying
  someone else to do it (section 3).

**What this doesn't fix.** Cyber Essentials answers "no certification". It doesn't answer the US-only region,
the reliance on one person or the backup disclaimer. It also doesn't assess our own application: bespoke parts
of web applications are out of scope [S1, D(vii)].

### Assumptions to confirm

- The business is based in the UK. The terms use UK working days and bill in sterling, but don't say so.
- One person runs it. The privacy policy names one individual as the operator.
- No Cyber Essentials certificate has been held in the last four years (this affects the discount).

## 2. Cyber Essentials gap checklist

Measured against [Requirements for IT Infrastructure v3.3][S1], April 2026, which applies to assessment accounts
created after 27 April 2026 [S2].

**Confirmed** means we found evidence, for the part named only. **Gap** means the evidence shows it isn't met.
**Check** means only the operator can answer. Google Cloud, AWS and two test machines' settings were read, not changed. Nothing was scanned.

### Likely scope

Certify the whole organisation. A partial scope has to be justified to the assessor [S1, D], and the free cyber
insurance needs whole-organisation certification [S3].

| Item | In scope? | Why |
| --- | --- | --- |
| Google Cloud, GitHub, Stripe, MailerSend, Calendly, Discord, Statuspage | Yes | Cloud services can't be excluded. Other accounts are listed in N2 |
| Main Mac | Yes | Used to run the business and administer production |
| M6 Mac mini | Yes | Runs our pull request reviewer and holds a service credential |
| x86 and storage test boxes | Probably | They connect to the internet and are used for development. No customer data is allowed on the x86 box |
| Raspberry Pi | Probably, until retired | Kept as a fallback until about 5 January 2027. Wiping it is simpler than certifying it |
| Phone or tablet | Check | Out of scope if used only for calls, texts or MFA apps. In scope if it opens work email, documents or admin pages |
| Home router | Probably not | A router the organisation didn't supply is out of scope, so each device needs its own firewall [S1, D(ii)]. Ask the certification body how this applies to a one-person business |
| Customers' own devices | No | [S1, Table 2] |

### Firewalls

| Requirement | Status | Evidence or next step |
| --- | --- | --- |
| Block unauthenticated inbound connections: Google Cloud | Confirmed live | `opteryx-infrastructure`: `network-terraform/firewall.tf` and `odata-terraform/firewall.tf` define the rules. On 30 December the only live inbound rule was SSH through Google's access proxy, and no server had a public address |
| Software firewall on every device | **Gap** | N1. The storage box and Raspberry Pi weren't checked |
| Inbound rules approved, with a business need | **Gap** | Reasons are in code comments, but no approval record was found. One host needs a decision: N3 |
| Router and firewall admin passwords changed, no admin page open to the internet | Check | |

### Secure configuration

| Requirement | Status | Evidence or next step |
| --- | --- | --- |
| Device lock and sign-in | Check | The main Mac has disk encryption on and guest access off. Confirm the PIN or password length and attempt limit on each device |
| Remove unused accounts and software | **Gap** | N4. Unused identities and old keys found in November have been disabled in part, not all deleted |
| Default passwords changed, auto-run off | Check | |
| Users authenticated before reaching data | Confirmed for the service | Google or GitHub sign-in, or a client ID and secret (public security page) |

### Security update management

| Requirement | Status | Evidence or next step |
| --- | --- | --- |
| High and critical fixes in within 14 days of release | **Gap** | We scan weekly, but the release check blocks only a subset of known-exploited flaws, and images are rebuilt only when we change something. Written on 30 December, not yet deployed: 14 services rebuild every Monday and install Debian's fixes as they build. The website, docs and Optyk images are not covered yet. The rule covers any fix rated critical or high, CVSS 7 or above, or with no severity given. Failing it for operating systems or applications is an automatic fail (IASME questions A6.4 and A6.5) [S4] |
| Operating system updates on servers and test machines | **Gap** | Worker servers install security updates daily, confirmed from Optyk's scan. Restarting them when an update needs it is written, not yet deployed. Other machines: N5 |
| Automatic updates on, where possible | Confirmed for the main Mac only | macOS and security updates install automatically. Check the other devices and the installed applications |
| Everything licensed and supported | Check | List each operating system, browser, email and office application, and router firmware, with its end-of-support date. Confirm how the assessor treats Debian 12 |

Optyk lists fixes older than 14 days for our own Google Cloud. Its 30 December scan was read on 31 December: some
are late, and none are in the 14 services above. The detail is in the private note. Optyk counts from the day a flaw
was published, not the day its fix came out, so it can overstate. It doesn't scan Optyk's own Google Cloud project.

### User access control

| Requirement | Status | Evidence or next step |
| --- | --- | --- |
| **MFA on every cloud service, for every user** | **Gap** | One exception, still there on 30 December: N6. All other accounts need checking. Missing MFA where the service offers it, even as a paid option, is an automatic fail [S2] |
| Separate accounts for admin work | **Gap** | N7. This applies to the main Mac. Check whether the everyday Google account also administers production |
| Accounts approved, unique and removed when unneeded | Check | One person makes this short: write a one-page process and a list of accounts |
| Least privilege for services | Partly confirmed | Several services moved to their own identities in November 2026. The rest needs a current review |
| Passwords | Check | Passwords are kept in a password manager. Confirm 12 characters or more, or MFA, everywhere |
| Process for a compromised account | Check | None found in writing |

### Malware protection

| Requirement | Status | Evidence or next step |
| --- | --- | --- |
| Protection active on every device | Check | The main Mac has Apple's built-in checks on. Ask the certification body whether they meet the anti-malware option, which includes blocking malicious websites |
| Linux servers and test boxes | Check | v3.3 lists anti-malware software for Windows and macOS, and approved-application lists for any device. Ask which evidence is expected for our Linux hosts and containers |

Backups are recommended but aren't a Cyber Essentials requirement [S1, C]. That work, including the restore test,
is in [the backup and durability design](HOSTED_BACKUP_AND_DURABILITY_DESIGN.md).

## 3. What a one-person operator needs

Neither standard was available to read in full: ISO's site refused automated access and its standards are paid,
and the AICPA criteria need an account. **Treat the wording below as second-hand until the documents are read.**

| Topic | ISO 27001 | SOC 2 |
| --- | --- | --- |
| Who assesses | A certification body. Choose one with UKAS accreditation for this activity, and check it in UKAS's directory [S5] | A CPA firm [S9]. Type 1 looks at design on one date, Type 2 at operation over a period, typically 3 to 12 months [V3] |
| Independent review | Internal audits must be objective and impartial [V1]. Guidance from an ISO and IAF expert group quotes ISO 9004: audits should be done by people not involved in the activity [S6]. It covers ISO 9001 and isn't binding | An adviser says there is no small-organisation exemption, and that below about three people the review has to come from outside [V2] |
| **In practice** | Pay an outside internal auditor. It can't be the certification body [V1] | Pay an outside reviewer. The CPA firm can't run the controls it examines [V2] |
| Segregation of duties | Control 5.3. Advisers say small organisations may use monitoring, audit trails and supervision where splitting duties isn't practical [V1] | The criteria reportedly accept "alternative control activities" where segregation isn't practical [V2]. The 2027 draft would restrict or monitor one person deploying code alone [V4] |
| Continuity cover | **No authoritative source found** on what is acceptable for one person | **No authoritative source found.** The 2027 draft expands availability to cover backup, recovery and resilience [V4] |

Substitutes worth having before any audit. These are our suggestions, not an accepted list:

- Admin logs copied somewhere the operator can't alter, reviewed on a schedule by someone outside.
- Production changes only through the release pipeline, with emergency access logged and reviewed later.
- A named person or firm with sealed emergency access, a runbook and a yearly rehearsal.
- A dated register of the risks we accept because one person holds every role.

A cheaper middle step may be IASME Cyber Assurance. It needs Cyber Essentials first, costs £320 to £600 + VAT
at Level 1 [S7], and has a shorter version for sole traders [U]. We haven't assessed it further.

## 4. Costs and effort

### Official prices

| Item | Price | Source and date |
| --- | --- | --- |
| Cyber Essentials, up to 9 staff | £320 + VAT a year | NCSC [S3], read 30 December 2026. ICAEW [S7], 31 October 2025, gives the same band |
| With the First Step Fund | 75% off a new certificate. £80 + VAT | Discount: GOV.UK [S8], 3 November 2026. The £80 figure: CyberSmart [V5], 13 November 2026 |
| Cyber Essentials Plus | Quoted individually | NCSC [S3] |
| CSA STAR Level 1 | Free [U] | CSA's price guide couldn't be opened. Confirm before starting |
| ISO 27001 and SOC 2 | No official price | Set by each certification body or CPA firm |

The fund runs until the end of March 2027 or until it runs out [S8]. Advisers say it needs a UK business with
fewer than 250 staff and no certificate in the last four years, and doesn't cover Plus [V5, V6]. **No source
says whether sole traders qualify.**

### Vendor and adviser estimates

| Item | Estimate | Source and date |
| --- | --- | --- |
| Cyber Essentials Plus | £1,395 to £3,000 | G-Cloud listings and IASME's knowledge hub [U]. Some listings date from 2024 |
| ISO 27001 certification audit, 1 employee | £6,250 (5 days at £1,250) | GRC Solutions [V7], 26 November 2025. ICAEW says from about £6,000 for a micro business [S7] |
| ISO 27001 extras | Outside internal audit, the standard itself, yearly surveillance audits | No reliable price found |
| SOC 2 Type 1 audit | $7,500 to $15,000 | Drata [V3], 25 March 2026 |
| SOC 2 Type 2 audit | $12,000 to $20,000 | Drata [V3] |
| SOC 2 penetration test | $5,000 to $15,000 | Drata [V3] |
| SOC 2 first year, under 15 people | About $15,000 | Probo [V8], undated |

The earlier upper figures (£15,000 for ISO 27001 and $30,500 for SOC 2) were not confirmed.

### The operator's time

| Scheme | Time | Source |
| --- | --- | --- |
| Cyber Essentials | Four days, and £1,894 in average spend, for a micro business | Government evaluation [S10], June 2023. It predates v3.3 |
| CSA STAR Level 1 | No estimate found. The questionnaire has 283 questions | CSA [S11], 19 February 2026 |
| ISO 27001, SOC 2 | No reliable estimate for one person found | Expect ongoing work every year, not a one-off |

## 5. Decisions and actions only the operator can take

### Decide

1. **Decided: the operator's own name.** The form accepts sole traders, who enter "none" as the company number, and
   the certificate can add a trading name [S12]. We couldn't confirm whether it could move to a company later.
2. **Which devices stay?** We recommend retiring the Raspberry Pi and listing every other machine.
3. **Is STAR Level 1 worth publishing?** It shows buyers our weak answers as well as our strong ones.
4. **Who could be the outside reviewer and emergency cover?** Naming someone helps with the one-person risk even
   without an audit.

### Do, in this order

1. Clear Optyk's late-fixes list, and decide how the servers and images outside the 14 services will meet 14 days.
2. Turn on MFA for every account in N2, and clear N6.
3. Fix N1 and N7, then check the same settings on every other device.
4. Decide N3, N4 and N5.
5. Ask IASME or a certification body: do sole traders qualify for the fund, how is a home router treated, and what
   is expected for Linux hosts?
6. Buy the assessment once the gaps are closed. Aim for the end of February 2027. You then have six months to
   finish [S2], though one adviser reports an earlier deadline of 15 March 2027 for some of the funding [U].
7. Sign the declaration. A board member or equivalent has to do it [S3].
8. If a buyer wants Plus, do it within three months of passing [S7].

Before answering any questionnaire, correct the draft `docs.opteryx/legal/security-overview.md`. It says MFA is
required, code is reviewed before merge and environments are separated. We found no evidence for the first two, and
our own November inventory contradicts the third. The draft isn't published.

### Wording for the security page, only after passing

> We hold Cyber Essentials, valid until [date]. It covers the devices and cloud services we use to run Opteryx.
> It isn't an audit of the query service itself.

## Sources

All read on 30 December 2026 unless marked.

**Official and professional bodies**

- [S1] NCSC, [Cyber Essentials: Requirements for IT Infrastructure v3.3][S1], April 2026. Read in full.
- [S2] IASME, [Upcoming changes to the scheme, April 2026][S2], 3 November 2025.
- [S3] NCSC, [Cyber Essentials overview][S3], undated.
- [S4] IASME's Danzell question set v16.3, read through our own summary in `optyk/docs/cyber-essentials-questions.md`,
  27 December 2026. The original wasn't opened.
- [S5] UKAS, [Accreditation and certification][S5], undated.
- [S6] ISO 9001 Auditing Practices Group, [Guidance on internal audits][S6], 19 July 2020. Not endorsed by ISO or IAF.
- [S7] ICAEW, [How do you become cyber certified?][S7], 31 October 2025.
- [S8] GOV.UK, [Cyber Essentials funding package][S8], 3 November 2026.
- [S9] AICPA, [Proposed update of the SOC 2 criteria][S9], 28 October 2026. The CPA point is from AICPA's
  [SOC 2 page](https://www.aicpa-cima.com/topic/audit-assurance/audit-and-assurance-greater-than-soc-2).
- [S10] DSIT, [Cyber Essentials process evaluation][S10], 22 June 2023, section 8.1.
- [S11] CSA, [CCM v4.1 transition timeline][S11], 19 February 2026. CSA accepts questionnaire versions 4.0 and 4.1 until
  December 2027; use 4.1.
- [S12] IASME's Danzell question set, questions A1.1 to A1.4, in a
  [copy hosted by a certification adviser](https://www.ukcybersecurity.co.uk/wp-content/uploads/CE-2026_Danzell-Question-Set.pdf), read 31 December 2026.

**Vendors and advisers, who sell related services**

- [V1] ISMS.online on [internal audit](https://www.isms.online/iso-27001/clause-9-2-internal-audit/) and
  [segregation of duties](https://www.isms.online/iso-27002/control-5-3-segregation-of-duties/), undated. Read
  partly as summaries. The certification body point is from search results only.
- [V2] TCSA, [SOC 2 for small teams](https://www.tcsa.in/learn/soc-2-for-small-teams), reviewed August 2026.
- [V3] Drata, [SOC 2 audit cost](https://drata.com/grc-central/soc-2/how-much-does-a-soc-2-audit-cost), 25 March 2026.
- [V4] EY, [2027 criteria updates](https://www.ey.com/en_us/insights/technology-risk/soc-2-trust-services-criteria-2027-updates), 22 December 2026.
- [V5] CyberSmart, [First Step Fund](https://support.cybersmart.co.uk/en/articles/899820-first-step-fund-eligibility-and-pricing), 13 November 2026.
- [V6] Odyssey, [First Step Fund](https://odyssey.uk/insights/cyber-essentials-first-step-fund/), 22 November 2026.
- [V7] GRC Solutions, [ISO 27001 cost](https://grcsolutions.io/iso27001-certification-costs), 26 November 2025.
- [V8] Probo, [SOC 2 cost](https://www.probo.com/blog/2025-03-04-what-is-soc2-cost), date unclear.

**[U] Unverified.** Seen only in search results; the page itself wasn't opened or refused access.

[S1]: https://www.ncsc.gov.uk/files/cyber-essentials-requirements-for-it-infrastructure-v3-3.pdf
[S2]: https://iasme.co.uk/articles/upcoming-changes-to-the-cyber-essentials-scheme-april-2026/
[S3]: https://www.ncsc.gov.uk/cyberessentials/overview
[S5]: https://www.ukas.com/accreditation/about/accreditation-vs-certification/
[S6]: https://committee.iso.org/files/live/sites/tc176/files/PDF%20APG%20New%20Disclaimer%2012-2023/ISO-TC%20176-TF_APG-InternalAudit.pdf
[S7]: https://www.icaew.com/insights/viewpoints-on-the-news/2025/oct-2025/how-do-you-become-cyber-certified
[S8]: https://www.gov.uk/government/publications/cyber-essentials-funding-package/cyber-essentials-funding-package
[S9]: https://www.aicpa-cima.com/news/article/aicpa-proposes-update-of-soc-2-r-trust-services-criteria-to-enhance-the-relevance-usability-and-value-of-cpas-reports
[S10]: https://www.gov.uk/government/publications/cyber-essentials-scheme-process-evaluation/cyber-essentials-scheme-process-evaluation
[S11]: https://cloudsecurityalliance.org/blog/2026/02/19/ccm-v4-1-transition-timeline
